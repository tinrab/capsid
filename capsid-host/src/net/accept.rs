use std::{
    error::Error as StdError,
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use capsid_protocol::reason;
use tokio::{
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use capsid_core::diagnostic;

use crate::error::{Error, Result};

const MAX_LOGGED_ERRORS: usize = 16;

// A permit from a bounded pool, or `busy` when the pool is exhausted.
pub fn admit(permits: &Arc<Semaphore>, what: &str) -> Result<OwnedSemaphorePermit> {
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
        TcpListener::accept(self).await.map(|(stream, _)| stream)
    }
}

impl Accept for UnixListener {
    type Stream = UnixStream;

    async fn accept(&mut self) -> io::Result<UnixStream> {
        UnixListener::accept(self).await.map(|(stream, _)| stream)
    }
}

pub struct ErrorLog {
    context: &'static str,
    count: AtomicUsize,
}

impl ErrorLog {
    pub const fn new(context: &'static str) -> Self {
        Self {
            context,
            count: AtomicUsize::new(0),
        }
    }

    pub fn report(&self, error: &(impl StdError + ?Sized)) {
        let count = self.count.fetch_add(1, Ordering::Relaxed);
        if count < MAX_LOGGED_ERRORS {
            diagnostic::error!("{}: {}", self.context, reason::for_log(error));
        } else if count == MAX_LOGGED_ERRORS {
            diagnostic::error!("{}: further errors suppressed", self.context);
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
) -> io::Result<()>
where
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
    .await
}

// As `serve_connections`, with the connection limit shared by every listener
// that holds the same `permits`; `rejected` runs for each connection closed
// over the limit.
pub async fn serve_with_permits<L, F, E>(
    mut listener: L,
    permits: Arc<Semaphore>,
    stop: CancellationToken,
    context: &'static str,
    mut rejected: impl FnMut(),
    mut serve: impl FnMut(L::Stream) -> F,
) -> io::Result<()>
where
    L: Accept,
    F: Future<Output = Result<(), E>> + Send + 'static,
    E: StdError + Send + 'static,
{
    let errors = Arc::new(ErrorLog::new(context));
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            () = stop.cancelled() => break Ok(()),
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            accepted = listener.accept() => {
                let stream = match accepted {
                    Ok(stream) => stream,
                    Err(error) => break Err(error),
                };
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
    };
    connections.shutdown().await;
    result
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
