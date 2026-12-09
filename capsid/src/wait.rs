use std::time::Duration;

use capsid_client::Client;
use capsid_error::{Error, Result};
use serde::de::DeserializeOwned;
use tokio::time::{Instant, sleep};

pub(crate) const INTERVAL: Duration = Duration::from_millis(100);

// Like `capsid_host::poll_until_async`, but the probe may keep state between
// observations, such as the last progress line it printed. That takes an
// `AsyncFnMut`, whose futures the compiler cannot prove `Send`, which the
// host's callers on worker tasks need.
pub(crate) async fn poll<T>(
    timeout: Duration,
    mut probe: impl AsyncFnMut() -> Result<Option<T>>,
) -> Result<Option<T>> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = probe().await? {
            return Ok(Some(value));
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(None);
        }

        sleep(INTERVAL.min(remaining)).await;
    }
}

pub(crate) async fn until<T>(
    timeout: Duration,
    probe: impl AsyncFnMut() -> Result<Option<T>>,
    pending: impl FnOnce() -> String,
) -> Result<T> {
    poll(timeout, probe)
        .await?
        .ok_or_else(|| Error::timed_out(pending()))
}

// The first observation is the record a request returned; later ones are
// fetched from `path`.
pub(crate) struct Observed<'a, T> {
    client: &'a Client,
    path: String,
    first: Option<T>,
}

impl<'a, T: DeserializeOwned> Observed<'a, T> {
    pub(crate) fn new(client: &'a Client, path: String, first: T) -> Self {
        Self {
            client,
            path,
            first: Some(first),
        }
    }

    pub(crate) async fn next(&mut self) -> Result<T> {
        match self.first.take() {
            Some(value) => Ok(value),
            None => Ok(self.client.get(&self.path).await?),
        }
    }
}
