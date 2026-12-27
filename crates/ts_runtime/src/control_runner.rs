use core::net::{Ipv4Addr, Ipv6Addr};
use std::sync::Arc;

use futures::{FutureExt, StreamExt, future::BoxFuture};
use kameo::{
    actor::{ActorRef, Spawn, WeakActorRef},
    error::{ActorStopReason, SendError},
    message::{Context, StreamMessage},
    prelude::{Message, ReplySender},
    reply::DelegatedReply,
    supervision::RestartPolicy,
};
use ts_control::{
    ControlDialer, DialPlan, Endpoint, Error as ControlError, Node, RegistrationError, StateUpdate,
    client::{HttpConn, handle_ping, map_stream, send_map_request},
};

use crate::{
    Task,
    derp_latency::{self, DerpLatencyMeasurer},
    direct,
    env::Env,
    kv,
    pace::Pace,
};

/// Actor responsible for maintaining the connection to control.
///
/// This actor is responsible for proxying the map response stream onto the message bus.
pub struct ControlRunner {
    params: Params,
    state: RegState,

    endpoints: Vec<Endpoint>,

    self_node: Option<Node>,
    pending_node_requests: Vec<PendingNodeRequest>,
    /// Everything that sends to this actor from outside and would go on doing so after a restart.
    feeds: Vec<tokio::task::AbortHandle>,
    started: std::time::Instant,
}

/// The response to [`AuthUrl`]: what the state of control server auth is.
#[derive(Debug, Clone, PartialEq, Eq, kameo::Reply)]
pub enum AuthResponse {
    /// The device is authorized.
    Authorized,
    /// The device is not authorized and an interactive auth URL is provided.
    InteractiveAuthRequired(url::Url),
    /// The device is not authorized because the key was rejected.
    ///
    /// Interactive auth is impossible (control server doesn't supply a URL in this case).
    KeyRejected,
}

enum RegState {
    NotRegistered {
        pending_auth_requests: Vec<ReplySender<AuthResponse>>,
    },
    AuthRequired(url::Url),
    Registered(HttpConn),
    AuthKeyRejected,
}

impl RegState {
    /// Update this to `new_state`, sending `value_for_pending` to any pending auth
    /// requests.
    fn update(&mut self, new_state: Self, value_for_pending: AuthResponse) {
        let old_state = core::mem::replace(self, new_state);

        if let RegState::NotRegistered {
            pending_auth_requests,
        } = old_state
        {
            for req in pending_auth_requests {
                req.send(value_for_pending.clone());
            }
        }
    }
}

/// Control runner args.
#[derive(Clone)]
pub struct Params {
    /// Control config.
    pub(crate) config: ts_control::Config,

    /// Auth key (if needed).
    pub(crate) auth_key: Option<String>,

    /// The [`Env`] for this actor.
    pub(crate) env: Env,

    /// Keeps its dials apart, also those before and after a restart.
    pub(crate) pace: Pace,
}

pub(crate) const KV_OWNER: ts_kv_store::Owner = ts_kv_store::Owner("control");

#[doc(hidden)]
#[derive(Debug, Clone, thiserror::Error)]
pub enum ControlRunnerError {
    #[error(transparent)]
    Control(#[from] ControlError),

    #[error(transparent)]
    Crate(#[from] crate::Error),
}

#[derive(Clone)]
struct AuthRequired(url::Url);

struct RegisterResult(Result<HttpConn, RegistrationError>);

impl kameo::Actor for ControlRunner {
    type Args = Params;
    type Error = ControlRunnerError;

    async fn on_start(params: Params, slf: ActorRef<Self>) -> Result<Self, Self::Error> {
        // Until there is a network: giving up would only start this actor again.
        let (started, client) = loop {
            params.pace.start(REDIAL_WAIT).await;
            // After the pause: this dial also answers every rebind that came during it.
            let started = std::time::Instant::now();
            // Not with `Env::ask`: when the device goes while this waits for control, the dialer has
            // stopped for good, and `Env::ask` would look for it without end.
            params.env.wait::<DialerActor>(None).await?;
            let dialer = params.env.lookup::<DialerActor>(None).await?;
            let dialed = dialer
                .ask(DialNext {
                    url: params.config.server_url.clone(),
                })
                .await;
            match dialed {
                Ok(client) => break (started, client),
                Err(SendError::HandlerError(e)) => {
                    tracing::warn!(error = %e, "dialing control, trying again");
                }
                Err(e) => return Err(crate::Error::from(e).with_actor_info(&dialer).into()),
            }
        };

        Task::supervise_with(&slf, {
            let aref = slf.downgrade();
            let client = client.clone();
            let params = params.clone();

            move || {
                let aref = aref.clone();
                let client = client.clone();
                let params = params.clone();

                async move {
                    let mut followup = None;

                    loop {
                        let result = ts_control::register(
                            &params.config,
                            &params.config.server_url,
                            params.auth_key.as_deref(),
                            followup,
                            &params.env.keys,
                            &client,
                        )
                        .await;

                        if let Err(RegistrationError::MachineNotAuthorized(Some(u))) = result {
                            tracing::warn!(auth_url = %u, "machine not authorized");
                            followup = Some(u.clone());

                            let Some(aref) = aref.upgrade() else {
                                // if the control runner is dead, we should die shortly, no reason
                                // to keep running.
                                return;
                            };

                            if let Err(e) = aref.tell(AuthRequired(u)).await {
                                tracing::error!(error = %e, "failed to tell control runner required auth");
                            }

                            continue;
                        }

                        let Some(aref) = aref.upgrade() else {
                            return;
                        };
                        drop(aref.tell(RegisterResult(result.map(|_| client))).await);

                        break;
                    }
                }
            }
        })
        .restart_policy(RestartPolicy::Transient)
        .spawn()
        .await;

        params.env.subscribe::<direct::NewEndpoints>(&slf).await?;
        params.env.subscribe::<crate::Rebind>(&slf).await?;
        let latency_feed = params
            .env
            .subscribe_store::<kv::DerpLatency>(&slf, KV_OWNER);

        DerpLatencyMeasurer::supervise(&slf, params.env.clone())
            .spawn()
            .await;

        params.env.register(None, &slf).await?;

        Ok(Self {
            state: RegState::NotRegistered {
                pending_auth_requests: Default::default(),
            },
            params,
            endpoints: Default::default(),
            self_node: None,
            pending_node_requests: Default::default(),
            feeds: vec![latency_feed],
            started,
        })
    }

    async fn on_stop(
        &mut self,
        _: WeakActorRef<Self>,
        _: ActorStopReason,
    ) -> Result<(), Self::Error> {
        // The restarted actor has the same address: the end of the old stream would stop it too.
        for feed in self.feeds.drain(..) {
            feed.abort();
        }
        Ok(())
    }
}

#[kameo::messages]
impl ControlRunner {
    /// Fetch the IPv4 address for this tailscale device.
    #[message(ctx)]
    pub fn ipv4(
        &mut self,
        ctx: &mut Context<Self, DelegatedReply<Option<Ipv4Addr>>>,
    ) -> DelegatedReply<Option<Ipv4Addr>> {
        if let Some(node) = &self.self_node {
            return ctx.reply(Some(node.tailnet_address.ipv4.addr()));
        }

        let (deleg, replier) = ctx.reply_sender();
        if let Some(replier) = replier {
            self.pending_node_requests
                .push(PendingNodeRequest::Ipv4(replier));
        }

        deleg
    }

    /// Fetch the IPv6 address for this tailscale device.
    #[message(ctx)]
    pub fn ipv6(
        &mut self,
        ctx: &mut Context<Self, DelegatedReply<Option<Ipv6Addr>>>,
    ) -> DelegatedReply<Option<Ipv6Addr>> {
        if let Some(node) = &self.self_node {
            return ctx.reply(Some(node.tailnet_address.ipv6.addr()));
        }

        let (deleg, replier) = ctx.reply_sender();
        if let Some(replier) = replier {
            self.pending_node_requests
                .push(PendingNodeRequest::Ipv6(replier));
        }

        deleg
    }

    /// Fetch the self node for this tailscale device.
    #[message(ctx)]
    pub fn self_node(
        &mut self,
        ctx: &mut Context<Self, DelegatedReply<Option<Node>>>,
    ) -> DelegatedReply<Option<Node>> {
        if let Some(node) = &self.self_node {
            return ctx.reply(Some(node.clone()));
        }

        let (deleg, replier) = ctx.reply_sender();
        if let Some(replier) = replier {
            self.pending_node_requests
                .push(PendingNodeRequest::SelfNode(replier));
        }

        deleg
    }

    /// Wait for a report of whether interactive auth is needed, and if so, what the URL is.
    #[message(ctx)]
    pub fn auth_url(
        &mut self,
        ctx: &mut Context<Self, DelegatedReply<AuthResponse>>,
    ) -> DelegatedReply<AuthResponse> {
        match &mut self.state {
            RegState::Registered(..) => ctx.reply(AuthResponse::Authorized),
            RegState::AuthRequired(u) => {
                ctx.reply(AuthResponse::InteractiveAuthRequired(u.clone()))
            }
            RegState::NotRegistered {
                pending_auth_requests,
            } => {
                let (deleg, replier) = ctx.reply_sender();
                if let Some(replier) = replier {
                    pending_auth_requests.push(replier);
                }

                deleg
            }
            RegState::AuthKeyRejected => ctx.reply(AuthResponse::KeyRejected),
        }
    }
}

impl ControlRunner {
    /// Start the runner, and start it again whenever it stops, for as long as `supervisor` runs.
    pub(crate) async fn keep_running(
        supervisor: &ActorRef<impl kameo::Actor>,
        params: Params,
    ) -> ActorRef<Self> {
        Self::supervise(supervisor, params)
            // It stops whenever control is to be dialed again, and an unstable network can ask for
            // that any number of times. `Params::pace` keeps the starts apart.
            .restart_limit(u32::MAX, REDIAL_WAIT)
            // While it waits for control it reads no messages. A full mailbox would hold up the bus
            // for every subscriber, and one more question would panic the registry (kameo 0.21.1,
            // `try_forward`), which ends the device.
            .spawn_with_mailbox(kameo::mailbox::unbounded())
            .await
    }

    /// Call `f` with a map request built from the current control actor state.
    ///
    /// `stream` dictates whether the request is built for a streaming netmap response or as a
    /// request to update to this node's fields in control.
    ///
    /// This takes a closure rather than returning the built request for lifetime reasons.
    async fn with_map_request<T>(
        &self,
        stream: bool,
        f: impl AsyncFnOnce(ts_control::MapRequest) -> T,
    ) -> T {
        let mut mrb = ts_control::MapRequestBuilder::new(&self.params.env.keys);

        mrb = if stream {
            mrb.as_stream()
        } else {
            mrb.as_request()
        };

        mrb = mrb.endpoints(self.endpoints.clone());

        if let Some(hostname) = self.params.config.hostname.as_deref() {
            mrb = mrb.hostname(hostname);
        }

        let store = self.params.env.kv_store();
        if let Some(id) = derp_latency::preferred_region(store, KV_OWNER) {
            mrb = mrb.preferred_derp(id);
        }

        if !store.DerpLatency.is_empty() {
            mrb = store.DerpLatency.with_iter(KV_OWNER, |latencies| {
                mrb.derp_latencies(
                    latencies.map(|(id, latency)| (ts_netcheck::latency_map_key(*id), *latency)),
                )
            });
        }

        let client_name = self.params.config.format_client_name();

        let mut request = mrb.build();
        let host_info = request.host_info.get_or_insert_default();
        host_info.app = &client_name;
        host_info.ipn_version = ts_control::PKG_VERSION;

        f(request).await
    }

    /// Whether control took the update. When it did not, its connection is dead.
    async fn update_map_request(&self) -> bool {
        let RegState::Registered(conn) = &self.state else {
            tracing::debug!("attempt to update map request while not registered");
            return true;
        };

        let sending = tokio::time::timeout(
            CONTROL_LIMIT,
            self.with_map_request(false, async |req| {
                send_map_request(
                    req,
                    &self.params.config.server_url.join("machine/map").unwrap(),
                    conn,
                )
                .await
            }),
        );
        tokio::select! {
            sent = sending => matches!(sent, Ok(Ok(_))),
            _ = self.params.env.rebound.notified() => false,
        }
    }
}

/// How long control has to take a connection or a request.
const CONTROL_LIMIT: core::time::Duration = core::time::Duration::from_secs(10);
/// The least time from one dial of control to the next.
const REDIAL_WAIT: core::time::Duration = core::time::Duration::from_secs(1);

impl Message<crate::Rebind> for ControlRunner {
    type Reply = ();

    async fn handle(&mut self, rebind: crate::Rebind, ctx: &mut Context<Self, Self::Reply>) {
        if rebind.0 < self.started {
            return;
        }
        tracing::info!("rebind: dialing control again");
        ctx.stop();
    }
}

impl Message<AuthRequired> for ControlRunner {
    type Reply = ();

    async fn handle(
        &mut self,
        AuthRequired(auth_url): AuthRequired,
        _ctx: &mut Context<Self, Self::Reply>,
    ) {
        let RegState::NotRegistered {
            pending_auth_requests,
        } = core::mem::replace(&mut self.state, RegState::AuthRequired(auth_url.clone()))
        else {
            tracing::warn!("got duplicate authrequired message");
            return;
        };

        for req in pending_auth_requests.into_iter() {
            req.send(AuthResponse::InteractiveAuthRequired(auth_url.clone()));
        }
    }
}

impl Message<RegisterResult> for ControlRunner {
    type Reply = ();

    #[tracing::instrument(skip_all, fields(result = ?msg.0))]
    async fn handle(&mut self, msg: RegisterResult, ctx: &mut Context<Self, Self::Reply>) {
        if matches!(self.state, RegState::Registered(..)) {
            tracing::warn!("got register result after already in registered state");
            return;
        }

        let conn = match msg.0 {
            Ok(conn) => conn,
            Err(RegistrationError::MachineNotAuthorized(None)) => {
                tracing::error!("auth key rejected");
                self.state
                    .update(RegState::AuthKeyRejected, AuthResponse::KeyRejected);

                return;
            }
            Err(e) => {
                tracing::error!(error = %e, "unable to register with control server");
                ctx.stop();
                return;
            }
        };

        self.state
            .update(RegState::Registered(conn.clone()), AuthResponse::Authorized);

        let reader = self.with_map_request(true, async |req| {
            let map_url = self.params.config.server_url.join("machine/map").unwrap();

            send_map_request(req, &map_url, &conn).await
        });
        let Ok(Ok(reader)) = tokio::time::timeout(CONTROL_LIMIT, reader).await else {
            tracing::warn!("control did not start the netmap, dialing again");
            ctx.stop();
            return;
        };

        let stream = map_stream(reader).map(Arc::new);

        self.feeds.push(
            ctx.actor_ref()
                .attach_stream(stream.boxed(), (), ())
                .abort_handle(),
        );
    }
}

enum PendingNodeRequest {
    Ipv4(ReplySender<Option<Ipv4Addr>>),
    Ipv6(ReplySender<Option<Ipv6Addr>>),
    SelfNode(ReplySender<Option<Node>>),
}

impl Message<StreamMessage<Arc<StateUpdate>, (), ()>> for ControlRunner {
    type Reply = ();

    async fn handle(
        &mut self,
        msg: StreamMessage<Arc<StateUpdate>, (), ()>,
        ctx: &mut Context<Self, Self::Reply>,
    ) {
        let msg = match msg {
            StreamMessage::Started(_) => {
                tracing::trace!("started listening to state updates");
                return;
            }

            StreamMessage::Next(msg) => msg,

            StreamMessage::Finished(_) => {
                tracing::error!("state update stream terminated");
                ctx.stop();
                return;
            }
        };

        if let RegState::Registered(conn) = &self.state
            && msg.ping.is_some()
        {
            // On its own: waiting here for an answer over a dead connection would stop this actor for good.
            let (msg, url, conn) = (
                msg.clone(),
                self.params.config.server_url.clone(),
                conn.clone(),
            );
            tokio::spawn(tokio::time::timeout(CONTROL_LIMIT, async move {
                let _ = handle_ping(&msg, &url, &conn).await;
            }));
        }

        if let Some(dial_plan) = &msg.dial_plan
            && self
                .params
                .env
                .ask::<DialerActor, _>(
                    None,
                    UpdateDialPlan {
                        dial_plan: dial_plan.clone(),
                    },
                    true,
                )
                .await
                .unwrap()
        {
            tracing::trace!(new_dial_plan = ?dial_plan);
        }

        if let Some(node) = msg.node.as_ref() {
            self.self_node = Some(node.clone());
        }

        if let Some(derp_map) = &msg.derp {
            let mut txn = self.params.env.kv_store().begin_transaction(KV_OWNER);
            txn.DerpMap.clear();
            for (id, region) in derp_map {
                txn.DerpMap.insert(*id, region.clone());
            }
            txn.commit().unwrap();
        }

        if let Err(e) = self.params.env.publish(msg).await {
            tracing::error!(error = %e, "publishing netmap update");
        }

        if let Some(node) = &self.self_node {
            for req in self.pending_node_requests.drain(..) {
                match req {
                    PendingNodeRequest::Ipv4(sender) => {
                        sender.send(Some(node.tailnet_address.ipv4.addr()));
                    }
                    PendingNodeRequest::Ipv6(sender) => {
                        sender.send(Some(node.tailnet_address.ipv6.addr()));
                    }
                    PendingNodeRequest::SelfNode(sender) => {
                        sender.send(Some(node.clone()));
                    }
                }
            }
        }
    }
}

impl Message<direct::NewEndpoints> for ControlRunner {
    type Reply = ();

    async fn handle(&mut self, msg: direct::NewEndpoints, ctx: &mut Context<Self, Self::Reply>) {
        if self.endpoints == msg.0.as_ref() {
            return;
        }

        self.endpoints = msg.0.to_vec();
        if !self.update_map_request().await {
            tracing::warn!("control did not take an update, dialing again");
            ctx.stop();
        }
    }
}

impl Message<ts_kv_store_kameo::Message<kv::Notification>> for ControlRunner {
    type Reply = ();

    async fn handle(
        &mut self,
        msg: ts_kv_store_kameo::Message<kv::Notification>,
        ctx: &mut Context<Self, Self::Reply>,
    ) {
        match msg {
            StreamMessage::Next(notifications) => {
                if kv::has_derp_latency(&notifications) && !self.update_map_request().await {
                    tracing::warn!("control did not take an update, dialing again");
                    ctx.stop();
                }
            }
            StreamMessage::Finished(()) => {
                tracing::error!("kv store subscription ended, resubscribing");
                let feed = self
                    .params
                    .env
                    .subscribe_store::<kv::DerpLatency>(ctx.actor_ref(), KV_OWNER);
                self.feeds.push(feed);
            }
            _ => {}
        }
    }
}

/// A step that connects to control in place of [`ControlDialer`], for tests.
pub(crate) type Dial =
    Arc<dyn Fn() -> BoxFuture<'static, Result<HttpConn, ControlError>> + Send + Sync>;

/// Control server dialer.
pub struct DialerActor {
    dialer: ControlDialer,
    instead: Option<Dial>,
    env: Env,
}

impl kameo::Actor for DialerActor {
    type Args = (Env, Option<Dial>);
    type Error = crate::Error;

    async fn on_start(
        (env, instead): Self::Args,
        slf: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        env.register(None, &slf).await?;

        Ok(Self {
            dialer: Default::default(),
            instead,
            env,
        })
    }
}

#[kameo::messages]
impl DialerActor {
    #[message]
    async fn dial_next(&mut self, url: url::Url) -> Result<HttpConn, ts_control::Error> {
        let dial = match &self.instead {
            Some(dial) => dial(),
            None => self
                .dialer
                .full_connect_next(&url, &self.env.keys.machine_keys)
                .boxed(),
        };
        tokio::time::timeout(CONTROL_LIMIT, dial)
            .await
            .unwrap_or(Err(ts_control::Error::NetworkError(
                ts_control::Operation::ConnectToControlServer,
            )))
    }

    #[message]
    fn update_dial_plan(&mut self, dial_plan: DialPlan) -> bool {
        self.dialer.update_dial_plan(&dial_plan)
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;
    use std::sync::Mutex;

    use kameo::error::Infallible;
    use tokio::{
        io::DuplexStream,
        sync::mpsc,
        task::JoinSet,
        time::{Instant, advance, sleep, timeout},
    };

    use super::*;
    use crate::Rebind;

    /// What comes of dialing [`Control`].
    #[derive(Clone, Copy)]
    enum Dialed {
        /// A connection on which control never says anything.
        Silence,
        /// A connection that ends at once.
        HangUp,
        /// No connection.
        Nothing,
    }

    /// A control server in memory.
    ///
    /// The tests run on tokio's paused clock, which the pace and all waits go by. kameo's restart
    /// limit and [`Rebind`] go by the real clock: it hardly moves meanwhile, so the limit is within
    /// reach, and it still tells what came first.
    struct Control {
        dialed: Mutex<Dialed>,
        dials: Mutex<Vec<Instant>>,
        connections: Mutex<Vec<DuplexStream>>,
    }

    impl Control {
        fn new(dialed: Dialed) -> Arc<Self> {
            Arc::new(Self {
                dialed: Mutex::new(dialed),
                dials: Default::default(),
                connections: Default::default(),
            })
        }

        fn becomes(&self, dialed: Dialed) {
            *self.dialed.lock().unwrap() = dialed;
        }

        fn dials(&self) -> Vec<Instant> {
            self.dials.lock().unwrap().clone()
        }

        async fn dial(&self) -> Result<HttpConn, ControlError> {
            self.dials.lock().unwrap().push(Instant::now());
            let dialed = *self.dialed.lock().unwrap();
            if let Dialed::Nothing = dialed {
                return Err(ControlError::NetworkError(
                    ts_control::Operation::ConnectToControlServer,
                ));
            }
            let (ours, theirs) = tokio::io::duplex(1 << 16);
            let connection = ts_http_util::http2::connect(ours).await?;
            if let Dialed::Silence = dialed {
                self.connections.lock().unwrap().push(theirs);
            }
            Ok(connection)
        }

        /// Waits for `count` dials in all.
        async fn dialed(&self, count: usize) {
            let dialing = async {
                while self.dials().len() < count {
                    sleep(REDIAL_WAIT / 10).await;
                }
            };
            if timeout(REDIAL_WAIT * 60, dialing).await.is_err() {
                panic!("no more than {} dials", self.dials().len());
            }
        }

        fn assert_dials_are_apart(&self) {
            let dials = self.dials();
            for (one, next) in dials.iter().zip(&dials[1..]) {
                let gap = *next - *one;
                assert!(gap >= REDIAL_WAIT, "{gap:?} between two dials");
            }
        }
    }

    /// Runs the dialer and the runner the way [`crate::Runtime`] does.
    struct Device;

    impl kameo::Actor for Device {
        type Args = (Env, Arc<Control>);
        type Error = Infallible;

        async fn on_start(
            (env, control): Self::Args,
            slf: ActorRef<Self>,
        ) -> Result<Self, Self::Error> {
            let dial: Dial = Arc::new(move || {
                let control = control.clone();
                async move { control.dial().await }.boxed()
            });
            DialerActor::supervise(&slf, (env.clone(), Some(dial)))
                .spawn()
                .await;
            let params = Params {
                config: Default::default(),
                auth_key: None,
                env,
                pace: Default::default(),
            };
            ControlRunner::keep_running(&slf, params).await;
            Ok(Self)
        }
    }

    /// A question that the runner can always answer: when it was started.
    struct Started;

    impl Message<Started> for ControlRunner {
        type Reply = Option<std::time::Instant>;

        async fn handle(&mut self, _: Started, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
            Some(self.started)
        }
    }

    /// A device whose runner has started, and so listens to the bus.
    async fn device(control: &Arc<Control>) -> (Env, ActorRef<Device>, ActorRef<ControlRunner>) {
        let env = Env::new(ts_keys::NodeState::generate());
        let device = Device::spawn((env.clone(), control.clone()));
        env.wait::<ControlRunner>(None).await.unwrap();
        let runner = env.lookup::<ControlRunner>(None).await.unwrap();
        (env, device, runner)
    }

    /// A device whose runner had control, and now waits for it.
    async fn device_without_control(
        control: &Arc<Control>,
    ) -> (Env, ActorRef<Device>, ActorRef<ControlRunner>) {
        let (env, device, runner) = device(control).await;
        control.becomes(Dialed::Nothing);
        env.publish_noretain(Rebind::now()).await.unwrap();
        control.dialed(3).await;
        (env, device, runner)
    }

    #[tokio::test(start_paused = true)]
    async fn a_burst_of_rebinds_does_not_use_up_the_runner() {
        let control = Control::new(Dialed::Silence);
        let (env, _device, runner) = device(&control).await;

        let mut last = (Rebind::now(), Instant::now());
        for _ in 0..20 {
            last = (Rebind::now(), Instant::now());
            env.publish_noretain(last.0).await.unwrap();
            sleep(Duration::from_millis(100)).await;
        }
        sleep(REDIAL_WAIT * 5).await;

        let started = runner.ask(Started).await.expect("the runner answers");
        assert!(started.unwrap() > last.0.0, "not started since the last");
        control.assert_dials_are_apart();
        // All that came during a pause are answered by one dial.
        let after = control.dials().iter().filter(|at| **at > last.1).count();
        assert_eq!(after, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_control_that_drops_every_connection_is_dialed_again() {
        let control = Control::new(Dialed::HangUp);
        let _device = device(&control).await;

        control.dialed(11).await;
        control.assert_dials_are_apart();
    }

    #[tokio::test(start_paused = true)]
    async fn a_runner_that_cannot_start_is_started_again() {
        let control = Control::new(Dialed::Silence);
        let env = Env::new(ts_keys::NodeState::generate());
        env.bus.kill();
        env.bus.wait_for_shutdown().await;
        let _device = Device::spawn((env, control.clone()));

        control.dialed(11).await;
        control.assert_dials_are_apart();
    }

    #[tokio::test(start_paused = true)]
    async fn a_rebind_after_a_quiet_time_dials_at_once() {
        let control = Control::new(Dialed::Silence);
        let (env, _device, _runner) = device(&control).await;
        sleep(REDIAL_WAIT * 10).await;

        let begun = Instant::now();
        env.publish_noretain(Rebind::now()).await.unwrap();
        control.dialed(2).await;

        let waited = control.dials()[1] - begun;
        assert!(waited < REDIAL_WAIT / 100, "{waited:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_runner_that_waits_for_control_does_not_hold_up_the_bus() {
        #[derive(Clone)]
        struct News;

        #[derive(kameo::Actor)]
        struct Listener(mpsc::UnboundedSender<News>);

        impl Message<News> for Listener {
            type Reply = ();

            async fn handle(&mut self, news: News, _: &mut Context<Self, Self::Reply>) {
                self.0.send(news).unwrap();
            }
        }

        let control = Control::new(Dialed::Silence);
        let (env, _device, runner) = device_without_control(&control).await;
        let (heard, mut news) = mpsc::unbounded_channel();
        let listener = Listener::spawn(Listener(heard));
        env.subscribe::<News>(&listener).await.unwrap();

        let publishing = async {
            for _ in 0..100 {
                // A full mailbox refuses the question. That is not what this is about.
                drop(runner.tell(Started).try_send());
            }
            for _ in 0..100 {
                env.publish_noretain(Rebind::now()).await.unwrap();
            }
            env.publish_noretain(News).await.unwrap();
            news.recv().await
        };
        let heard = timeout(Duration::from_secs(1), publishing).await;
        assert!(heard.expect("the bus goes on").is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn questions_to_a_runner_that_waits_for_control_are_answered_later() {
        let control = Control::new(Dialed::Silence);
        let (env, _device, _runner) = device_without_control(&control).await;

        let mut questions = JoinSet::new();
        for _ in 0..100 {
            let env = env.clone();
            questions.spawn(async move { env.ask::<ControlRunner, _>(None, Started, false).await });
        }
        sleep(REDIAL_WAIT * 5).await;
        assert!(questions.try_join_next().is_none(), "answered or refused");

        control.becomes(Dialed::Silence);
        let answers = timeout(REDIAL_WAIT * 2, questions.join_all()).await;
        assert!(answers.expect("answers").iter().all(Result::is_ok));
    }

    #[tokio::test(start_paused = true)]
    async fn a_runner_that_waits_for_control_ends_with_its_device() {
        for shut_down in [true, false] {
            let control = Control::new(Dialed::Silence);
            let (env, device, runner) = device_without_control(&control).await;

            // A shutdown keeps its reference to the device until the end, a drop has none.
            let _device = if shut_down {
                device.stop_gracefully().await.unwrap();
                Some(device)
            } else {
                drop(device);
                None
            };
            // Not by a sleep: with a runner that never waits, the paused clock would stand still.
            for _ in 0..1000 {
                advance(REDIAL_WAIT / 100).await;
            }

            let dials = control.dials().len();
            assert!(!runner.is_alive(), "shut down: {shut_down}, {dials} dials");
            assert!(env.registry.is_alive(), "shut down: {shut_down}, panicked");
        }
    }
}
