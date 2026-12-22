use std::time::Duration;

use tokio::time::{self, Instant};

use crate::error::{Error, Result};

pub fn timed_out(what: &str) -> Error {
    Error::timed_out(format!("{what} timed out"))
}

pub async fn poll_until_async<T, E, F>(
    timeout: Duration,
    interval: Duration,
    mut probe: impl FnMut() -> F,
) -> Result<Option<T>, E>
where
    F: Future<Output = Result<Option<T>, E>>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = probe().await? {
            return Ok(Some(value));
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(None);
        }

        time::sleep(interval.min(remaining)).await;
    }
}

pub async fn with_deadline<T>(
    timeout: Duration,
    what: &str,
    future: impl Future<Output = T>,
) -> Result<T> {
    // no-slop-allow: no-discarded-error -- `Elapsed` says only that the time passed, which the message states
    time::timeout(timeout, future)
        .await
        .map_err(|_| timed_out(what))
}
