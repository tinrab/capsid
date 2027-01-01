use std::time::Duration;

use capsid_client::{Client, Query};
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    api::route,
    event::{MAX_LIMIT, Page},
};
use serde::de::DeserializeOwned;
use tokio::time::{Instant, sleep};

pub(crate) const POLL_INTERVAL: Duration = Duration::from_millis(100);

const SETTLE_DELAY: Duration = Duration::from_millis(50);

// A record that a probe reads can also change without an event, such as the
// progress of a checkpoint, and is looked at again after this long.
const EVENT_TIMEOUT: Duration = Duration::from_secs(1);

// The position in the daemon's events after which a probe looked.
struct Cursor<'a> {
    client: &'a Client,

    after: u64,
}

impl<'a> Cursor<'a> {
    // Past every event, so the answer holds only the newest position.
    async fn now(client: &'a Client) -> Result<Self> {
        let mut cursor = Self {
            client,
            after: u64::MAX,
        };
        cursor.read(Duration::ZERO).await?;
        Ok(cursor)
    }

    async fn read(&mut self, wait: Duration) -> Result<()> {
        let path = Query::new(route::EVENTS)
            .with("limit", MAX_LIMIT)
            .with("after", self.after)
            .with("wait_ms", millis(wait))
            .into_path();
        let page: Page = self.client.get(&path).await?;
        self.after = page.next;
        Ok(())
    }
}

// What a look at something that Capsid works on found.
pub(crate) enum Progress<T> {
    Done(T),

    // With what it waits for.
    Pending(String),
}

impl<T> Progress<T> {
    pub(crate) fn map<U>(self, done: impl FnOnce(T) -> U) -> Progress<U> {
        match self {
            Self::Done(value) => Progress::Done(done(value)),
            Self::Pending(status) => Progress::Pending(status),
        }
    }
}

// Waits for a record of the cluster. The probe looks again when something in
// the caller's projects changed.
pub(crate) async fn until_changed<T>(
    client: &Client,
    timeout: Duration,
    mut probe: impl AsyncFnMut() -> Result<Option<T>>,
    pending: impl FnOnce() -> String,
) -> Result<T> {
    poll_changes(client, timeout, &mut probe)
        .await?
        .ok_or_else(|| Error::timed_out(pending()))
}

pub(crate) async fn poll_changes<T>(
    client: &Client,
    timeout: Duration,
    mut probe: impl AsyncFnMut() -> Result<Option<T>>,
) -> Result<Option<T>> {
    let mut changes = Changes::create(client, timeout).await?;
    loop {
        if let Some(value) = probe().await? {
            return Ok(Some(value));
        }

        if !changes.next().await? {
            return Ok(None);
        }
    }
}

// The changes in the caller's projects, for as long as someone waits for one.
pub(crate) struct Changes<'a> {
    cursor: Cursor<'a>,

    timeout: Duration,

    deadline: Instant,
}

impl<'a> Changes<'a> {
    pub(crate) async fn create(client: &'a Client, timeout: Duration) -> Result<Self> {
        Ok(Self {
            cursor: Cursor::now(client).await?,
            timeout,
            deadline: Instant::now() + timeout,
        })
    }

    // Leaves out of the wait the time that has passed.
    pub(crate) fn start_over(&mut self) {
        self.deadline = Instant::now() + self.timeout;
    }

    // Returns when it's time to look again, or false once the wait is over.
    pub(crate) async fn next(&mut self) -> Result<bool> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(false);
        }

        self.cursor.read(EVENT_TIMEOUT.min(remaining)).await?;
        // Events come in groups, and one look covers them.
        sleep(SETTLE_DELAY.min(remaining)).await;
        Ok(true)
    }
}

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

        sleep(POLL_INTERVAL.min(remaining)).await;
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
