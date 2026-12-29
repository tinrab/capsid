use std::{
    future, io,
    net::{SocketAddrV4, TcpListener},
    sync::mpsc,
    thread::{self, JoinHandle},
};

use capsid_core::thread::JoinExt as _;
use capsid_error::{Error, Result};
use capsid_host::net::Accept;
use capsid_model::PublishedPort;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::{
    net::{TcpListener as TokioListener, TcpStream},
    runtime::Builder,
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

const BACKLOG: i32 = 128;

// Binds a published host port, ready to hand to a Tokio runtime.
fn bind(port: &PublishedPort) -> Result<TcpListener> {
    let address = SocketAddrV4::new(port.bind_address, port.host_port.get());
    let socket = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    socket.bind(&address.into()).map_err(|error| {
        let error = Error::from(error);
        Error::failure(error.category(), format!("cannot publish TCP {address}")).with_source(error)
    })?;
    socket.listen(BACKLOG)?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

pub(crate) fn bind_all(ports: &[PublishedPort]) -> Result<Vec<(TcpListener, PublishedPort)>> {
    ports
        .iter()
        .map(|port| Ok((bind(port)?, port.clone())))
        .collect()
}

// What a server's listeners share with whoever closes them. Each holds a copy,
// and drops it once its socket is closed.
#[derive(Clone)]
pub(crate) struct Listening {
    stop: CancellationToken,

    _open: mpsc::Sender<()>,
}

// Closes listeners without ending the connections they accepted.
pub(crate) struct Closing {
    stop: CancellationToken,

    closed: mpsc::Receiver<()>,
}

impl Listening {
    pub(crate) fn pair() -> (Self, Closing) {
        let stop = CancellationToken::new();
        let (open, closed) = mpsc::channel();
        let closing = Closing {
            stop: stop.clone(),
            closed,
        };
        (Self { stop, _open: open }, closing)
    }
}

impl Closing {
    // Returns once every port can be bound again.
    pub(crate) fn close(self) {
        self.stop.cancel();
        // Nothing is ever sent: this ends when the last copy is dropped.
        let _ = self.closed.recv();
    }
}

pub(crate) struct PortListener {
    // With its share of what the server's listeners hold, until it is closed.
    open: Option<(TokioListener, Listening)>,
}

impl Accept for PortListener {
    type Stream = TcpStream;

    async fn accept(&mut self) -> io::Result<TcpStream> {
        if let Some((listener, listening)) = &mut self.open {
            let stop = listening.stop.clone();
            tokio::select! {
                accepted = Accept::accept(listener) => return accepted,
                () = stop.cancelled() => self.open = None,
            }
        }

        // The server goes on for the connections it has.
        future::pending().await
    }
}

// Serves every bound port on its own task until one fails or all end.
pub(crate) async fn serve_ports<F, S>(
    listeners: Vec<(TcpListener, PublishedPort)>,
    listening: Listening,
    mut serve: F,
) -> Result<()>
where
    F: FnMut(PortListener, PublishedPort) -> S,
    S: Future<Output = Result<()>> + Send + 'static,
{
    let mut ports = JoinSet::new();
    for (listener, binding) in listeners {
        let listener = PortListener {
            open: Some((TokioListener::from_std(listener)?, listening.clone())),
        };
        ports.spawn(serve(listener, binding));
    }

    drop(listening);

    while let Some(joined) = ports.join_next().await {
        joined??;
    }
    Ok(())
}

// A server on its own thread and current-thread runtime, for owners that are
// themselves synchronous, such as a VM supervisor. Dropping it stops the server.
pub(crate) struct ServerThread {
    name: &'static str,

    stop: CancellationToken,

    thread: Option<JoinHandle<Result<()>>>,
}

impl ServerThread {
    pub(crate) fn spawn<F>(
        name: &'static str,
        serve: impl FnOnce(CancellationToken) -> F + Send + 'static,
    ) -> Result<Self>
    where
        F: Future<Output = Result<()>>,
    {
        let stop = CancellationToken::new();
        let token = stop.clone();
        let thread = thread::Builder::new().name(name.into()).spawn(move || {
            // no-slop-allow: no-runtime-builder -- a server thread serves synchronous owners on a runtime of its own
            Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(serve(token))
        })?;
        Ok(Self {
            name,
            stop,
            thread: Some(thread),
        })
    }

    pub(crate) fn stop(&self) {
        self.stop.cancel();
    }

    // Fails once the server has ended without being asked to stop.
    pub(crate) fn check(&mut self) -> Result<()> {
        let ended = self.thread.as_ref().is_some_and(JoinHandle::is_finished);
        if !ended || self.stop.is_cancelled() {
            return Ok(());
        }

        if let Some(thread) = self.thread.take() {
            thread.join_named(self.name)??;
        }
        Err(Error::internal(format!("{} exited", self.name)))
    }
}

impl Drop for ServerThread {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
