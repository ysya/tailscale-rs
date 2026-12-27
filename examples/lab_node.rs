//! A device of the lab tailnet in `lab/`. `lab_node serve` runs it, `lab_node do <command>` asks it
//! something:
//!
//! ```text
//! status                                 sign-in <url>, no answer, or
//!                                        authorized <name> <ipv4> expires=<time or never>
//! devices                                one line per peer: name, IPv4, status, subnets
//! dial <name or ip> <port>               ok <ms> <first line received>
//! pull <name or ip> <port>               receives until the peer closes: bytes and MB/s
//! push <name or ip> <port> <megabytes>   sends that much and waits for the peer to close: MB/s and
//!                                        what the peer said
//! rebind                                 what an application does after a change of network
//! renew                                  runs a second device with a new node key and the same
//!                                        machine key; from then on both answer, as `old` and `new`
//! ```
//!
//! Anything that fails answers `error <text>`. `LAB_DIR` holds the keys and the socket, and
//! `LAB_CONTROL` is the control server's URL.

use std::{
    net::IpAddr,
    os::unix::fs::PermissionsExt,
    sync::Arc,
    time::{Duration, Instant},
};

use tailscale::{
    AuthState, Config, Device, NodeInfo, config::load_key_file, keys::PersistState,
    netstack::TcpStream,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::OnceCell,
    time::timeout,
};
use tracing_subscriber::{
    EnvFilter, Layer, filter::filter_fn, fmt, layer::SubscriberExt, util::SubscriberInitExt,
};

type AnyError = Box<dyn std::error::Error + Send + Sync>;

const KEYS: &str = "tsrs_keys.json";
const SOCKET: &str = "sock";

/// How long control has to say something for `status`.
const STATUS_LIMIT: Duration = Duration::from_secs(5);
/// How long the network has for each step of the other commands.
const LIMIT: Duration = Duration::from_secs(15);

struct Lab {
    device: Device,
    renewed: OnceCell<Device>,
}

#[tokio::main]
async fn main() -> Result<(), AnyError> {
    let dir = std::env::var_os("LAB_DIR").ok_or("LAB_DIR is not set")?;
    std::fs::create_dir_all(&dir)?;
    // The socket is opened by its bare name: a full path can be longer than a socket's may be.
    std::env::set_current_dir(dir)?;

    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.split_first() {
        Some((mode, [])) if mode == "serve" => serve().await,
        Some((mode, command)) if mode == "do" => ask(&command.join(" ")).await,
        _ => Err("usage: lab_node serve | lab_node do <command>".into()),
    }
}

async fn ask(command: &str) -> Result<(), AnyError> {
    let mut stream = UnixStream::connect(SOCKET).await?;
    stream.write_all(format!("{command}\n").as_bytes()).await?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await?;
    println!("{answer}");
    Ok(())
}

async fn serve() -> Result<(), AnyError> {
    // Whoever has the sign-in link can add a device, and the library logs it: in a field of its own,
    // and at the trace level inside the registration's body.
    let without_link = filter_fn(|event| {
        event.fields().field("auth_url").is_none() && *event.level() <= tracing::Level::DEBUG
    });
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with(fmt::layer().with_ansi(false).with_filter(without_link))
        .init();

    let keys = load_key_file(KEYS, Default::default()).await?;
    let lab = Arc::new(Lab {
        device: device("lab-node", keys).await?,
        renewed: OnceCell::new(),
    });

    if std::fs::exists(SOCKET)? {
        std::fs::remove_file(SOCKET)?;
    }
    let listener = UnixListener::bind(SOCKET)?;
    std::fs::set_permissions(SOCKET, std::fs::Permissions::from_mode(0o600))?;

    loop {
        let (stream, _) = listener.accept().await?;
        let lab = lab.clone();
        tokio::spawn(async move {
            let mut stream = BufReader::new(stream);
            let mut command = String::new();
            if stream.read_line(&mut command).await.is_ok() {
                let answer = lab.answer(&command).await;
                // The other side may have given up waiting.
                drop(stream.write_all(answer.as_bytes()).await);
            }
        });
    }
}

async fn device(name: &str, keys: PersistState) -> Result<Device, AnyError> {
    let mut config = Config::from(keys);
    config.requested_hostname = Some(name.into());
    config.control_server_url = std::env::var("LAB_CONTROL")?.parse()?;
    Ok(Device::new(&config, None).await?)
}

impl Lab {
    async fn answer(&self, command: &str) -> String {
        let words: Vec<&str> = command.split_whitespace().collect();
        if words == ["renew"] {
            return match self.renewed.get_or_try_init(renew).await {
                Ok(_) => "renewing".into(),
                Err(e) => format!("error {e}"),
            };
        }

        let Some(renewed) = self.renewed.get() else {
            return answer(&self.device, &words).await;
        };
        let (old, new) = tokio::join!(answer(&self.device, &words), answer(renewed, &words));
        let prefixed = |name: &str, answer: String| {
            let lines: Vec<String> = answer.lines().map(|l| format!("{name} {l}")).collect();
            lines.join("\n")
        };
        format!("{}\n{}", prefixed("old", old), prefixed("new", new))
    }
}

async fn renew() -> Result<Device, AnyError> {
    let keys = PersistState {
        node_key: PersistState::default().node_key,
        ..load_key_file(KEYS, Default::default()).await?
    };
    device("lab-node-new", keys).await
}

async fn answer(dev: &Device, words: &[&str]) -> String {
    let answer = match words {
        ["status"] => return status(dev).await,
        ["devices"] => within(dev.peers())
            .await
            .map(|peers| peers.iter().map(line).collect::<Vec<_>>().join("\n")),
        ["dial", host, port] => dial(dev, host, port).await,
        ["pull", host, port] => pull(dev, host, port).await,
        ["push", host, port, megabytes] => push(dev, host, port, megabytes).await,
        ["rebind"] => within(dev.rebind()).await.map(|()| "rebound".into()),
        _ => Err("unknown command".into()),
    };
    answer.unwrap_or_else(|e| format!("error {e}"))
}

async fn status(dev: &Device) -> String {
    let status = async {
        Ok::<_, tailscale::Error>(match dev.is_authorized().await? {
            AuthState::NotAuthorized(url) => format!("sign-in {url}"),
            AuthState::Authorized => {
                let node = dev.self_node().await?;
                let expires = match node.node_key_expiry {
                    // A key without an end can also arrive as the year 1.
                    Some(time) if time.as_second() > 0 => time.to_string(),
                    _ => "never".into(),
                };
                let ip = node.tailnet_address.ipv4.addr();
                format!("authorized {} {ip} expires={expires}", node.hostname)
            }
        })
    };
    match timeout(STATUS_LIMIT, status).await {
        Err(_) => "no answer".into(),
        Ok(Ok(status)) => status,
        Ok(Err(e)) => format!("error {e}"),
    }
}

fn line(peer: &NodeInfo) -> String {
    let subnets: Vec<String> = peer
        .accepted_routes
        .iter()
        .filter(|route| route.prefix_len() < route.max_prefix_len())
        .map(ToString::to_string)
        .collect();
    let ip = peer.tailnet_address.ipv4.addr();
    format!(
        "{} {ip} {} [{}]",
        peer.hostname,
        peer.status,
        subnets.join(" ")
    )
}

async fn dial(dev: &Device, host: &str, port: &str) -> Result<String, AnyError> {
    let begun = Instant::now();
    let stream = within(connect(dev, host, port)).await?;
    let mut first = String::new();
    within(BufReader::new(stream.take(1024)).read_line(&mut first)).await?;
    if first.is_empty() {
        return Err("closed before it said anything".into());
    }
    Ok(format!(
        "ok {} {}",
        begun.elapsed().as_millis(),
        first.trim_end()
    ))
}

async fn pull(dev: &Device, host: &str, port: &str) -> Result<String, AnyError> {
    let mut stream = within(connect(dev, host, port)).await?;
    let begun = Instant::now();
    let mut buffer = vec![0; 1 << 16];
    let mut received = 0;
    loop {
        match within(stream.read(&mut buffer)).await? {
            0 => return Ok(format!("{received} bytes, {}", speed(received, begun))),
            n => received += n,
        }
    }
}

async fn push(dev: &Device, host: &str, port: &str, megabytes: &str) -> Result<String, AnyError> {
    let total = megabytes.parse::<usize>()? * 1_000_000;
    let mut stream = within(connect(dev, host, port)).await?;
    let begun = Instant::now();
    let buffer = vec![0; 1 << 16];
    let mut sent = 0;
    while sent < total {
        let chunk = buffer.len().min(total - sent);
        sent += within(stream.write(&buffer[..chunk])).await?;
    }
    within(stream.shutdown()).await?;
    let mut said = String::new();
    within(stream.read_to_string(&mut said)).await?;
    Ok(format!(
        "{}, the peer said: {}",
        speed(total, begun),
        said.trim_end()
    ))
}

async fn connect(dev: &Device, host: &str, port: &str) -> Result<TcpStream, AnyError> {
    let ip: IpAddr = match host.parse() {
        Ok(ip) => ip,
        Err(_) => {
            let peer = dev.peer_by_name(host).await?.ok_or("no such device")?;
            peer.tailnet_address.ipv4.addr().into()
        }
    };
    Ok(dev.tcp_connect((ip, port.parse()?).into()).await?)
}

async fn within<T, E: Into<AnyError>>(
    step: impl Future<Output = Result<T, E>>,
) -> Result<T, AnyError> {
    timeout(LIMIT, step)
        .await
        .map_err(|_| "timed out")?
        .map_err(Into::into)
}

fn speed(bytes: usize, begun: Instant) -> String {
    format!(
        "{:.1} MB/s",
        bytes as f64 / 1e6 / begun.elapsed().as_secs_f64()
    )
}
