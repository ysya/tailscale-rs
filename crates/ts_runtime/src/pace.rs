use core::time::Duration;
use std::sync::Arc;

use tokio::{
    sync::Mutex,
    time::{Instant, sleep_until},
};

/// Keeps an actor that is restarted without a limit from starting too often.
///
/// Clones share the time of the last start, so a pace among the actor's arguments outlives its
/// restarts.
#[derive(Clone, Default)]
pub struct Pace(Arc<Mutex<Option<Instant>>>);

impl Pace {
    /// Wait until `gap` after the last start, and take now for the time of this one.
    pub async fn start(&self, gap: Duration) {
        let mut last = self.0.lock().await;
        if let Some(last) = *last {
            sleep_until(last + gap).await;
        }
        *last = Some(Instant::now());
    }
}
