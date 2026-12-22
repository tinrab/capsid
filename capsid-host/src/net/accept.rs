use std::{
    error::Error as StdError,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::{
    ErrorReport as _,
    diagnostic::{self, Repeated},
    sync::lock,
    throttle::Every,
};
use capsid_protocol::reason;
use tokio::{
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time,
};
use tokio_util::sync::CancellationToken;

use crate::error::{Error, Result};

const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

const MAX_LOGGED_ERRORS: usize = 16;

const LOGGED_ERRORS_INTERVAL: Duration = Duration::from_mins(1);

// A permit from a bounded pool, or `busy` when the pool is exhausted.
pub fn admit(permits: &Arc<Semaphore>, what: &str) -> Result<OwnedSemaphorePermit> {
    // no-slop-allow: no-discarded-error -- nothing closes a pool, so the permits are gone, which the message states
    Arc::clone(permits)
        .try_acquire_owned()
        .map_err(|_| Error::busy(format!("{what} capacity is unavailable")))
}

pub trait Accept {
    type Stream: Send + 'static;

    fn accept(&mut self) -> impl Future<Output = io::Result<Self::Stream>> + Send;
}

impl Accept for TcpListener {
    type Stream = TcpStream;

    async fn accept(&mut self) -> io::Result<TcpStream> {
        Self::accept(self).await.map(|(stream, _)| stream)
    }
}

impl Accept for UnixListener {
    type Stream = UnixStream;

    async fn accept(&mut self) -> io::Result<UnixStream> {
        Self::accept(self).await.map(|(stream, _)| stream)
    }
}

// Accepts from a listener for as long as its owner lives: a failed accept, such
// as one out of descriptors, is logged, and tried again after a pause.
pub struct Acceptor<L> {
    listener: L,

    what: String,

    failures: Repeated,
}

impl<L: Accept> Acceptor<L> {
    pub fn new(listener: L, context: &'static str) -> Self {
        Self {
            listener,
            what: format!("{context}: accept"),
            failures: Repeated::default(),
        }
    }

    // Loses no connection when the caller drops the future to do other work.
    pub async fn next(&mut self) -> L::Stream {
        loop {
            match self.listener.accept().await {
                Ok(stream) => {
                    self.failures.update(&self.what, None);
                    return stream;
                }
                Err(error) => self
                    .failures
                    .update(&self.what, Some(error.report().to_string())),
            }

            time::sleep(ACCEPT_RETRY_DELAY).await;
        }
    }
}

// The failures of single connections, which say little about each other, so
// that a peer which keeps failing can't flood the log.
pub struct ErrorLog {
    context: &'static str,

    logged: Mutex<Logged>,
}

struct Logged {
    interval: Every,

    count: usize,
}

impl ErrorLog {
    pub const fn new(context: &'static str) -> Self {
        Self {
            context,
            logged: Mutex::new(Logged {
                interval: Every::new(LOGGED_ERRORS_INTERVAL),
                count: 0,
            }),
        }
    }

    pub fn report(&self, error: &(impl StdError + ?Sized)) {
        let count = {
            let mut logged = lock(&self.logged);
            if logged.interval.due() {
                logged.count = 0;
            }

            logged.count += 1;
            logged.count
        };
        if count <= MAX_LOGGED_ERRORS {
            diagnostic::error!("{}: {}", self.context, reason::for_log(error));
        } else if count == MAX_LOGGED_ERRORS + 1 {
            diagnostic::error!(
                "{}: further errors within a minute are left out",
                self.context
            );
        }
    }
}

// Accepts until `stop`, serving at most `limit` connections at once; a
// connection over the limit is closed at once. Connection errors are logged.
pub async fn serve_connections<L, F, E>(
    listener: L,
    limit: usize,
    stop: CancellationToken,
    context: &'static str,
    serve: impl FnMut(L::Stream) -> F,
) where
    L: Accept,
    F: Future<Output = Result<(), E>> + Send + 'static,
    E: StdError + Send + 'static,
{
    serve_with_permits(
        listener,
        Arc::new(Semaphore::new(limit)),
        stop,
        context,
        || {},
        serve,
    )
    .await;
}

// As `serve_connections`, with the connection limit shared by every listener
// that holds the same `permits`; `rejected` runs for each connection closed
// over the limit.
pub async fn serve_with_permits<L, F, E>(
    listener: L,
    permits: Arc<Semaphore>,
    stop: CancellationToken,
    context: &'static str,
    mut rejected: impl FnMut(),
    mut serve: impl FnMut(L::Stream) -> F,
) where
    L: Accept,
    F: Future<Output = Result<(), E>> + Send + 'static,
    E: StdError + Send + 'static,
{
    let errors = Arc::new(ErrorLog::new(context));
    let mut acceptor = Acceptor::new(listener, context);
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            () = stop.cancelled() => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            stream = acceptor.next() => {
                let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
                    rejected();
                    continue;
                };
                connections.spawn(connection(
                    serve(stream),
                    permit,
                    stop.clone(),
                    Arc::clone(&errors),
                ));
            }
        }
    }

    connections.shutdown().await;
}

async fn connection<E: StdError>(
    serving: impl Future<Output = Result<(), E>>,
    _permit: OwnedSemaphorePermit,
    stop: CancellationToken,
    errors: Arc<ErrorLog>,
) {
    tokio::select! {
        () = stop.cancelled() => {}
        result = serving => {
            if let Err(error) = result {
                errors.report(&error);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use tokio::sync::mpsc;

    use super::*;

    struct Flaky(mpsc::UnboundedReceiver<io::Result<u8>>);

    impl Accept for Flaky {
        type Stream = u8;

        async fn accept(&mut self) -> io::Result<u8> {
            self.0
                .recv()
                .await
                .unwrap_or_else(|| Err(io::ErrorKind::ConnectionAborted.into()))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_a_listener_outlives_failed_accepts() -> Result {
        let (accepted, listener) = mpsc::unbounded_channel();
        accepted.send(Err(io::ErrorKind::ConnectionAborted.into()))?;
        accepted.send(Ok(1))?;
        accepted.send(Err(io::ErrorKind::ConnectionAborted.into()))?;
        accepted.send(Ok(2))?;
        let mut acceptor = Acceptor::new(Flaky(listener), "test");
        assert_eq!(acceptor.next().await, 1);
        assert_eq!(acceptor.next().await, 2);
        Ok(())
    }

    #[test]
    fn test_an_error_log_counts_each_error_within_its_interval() {
        let log = ErrorLog::new("test");
        for _ in 0..=MAX_LOGGED_ERRORS {
            log.report(&Error::busy("full"));
        }
        assert_eq!(lock(&log.logged).count, MAX_LOGGED_ERRORS + 1);
    }
}
