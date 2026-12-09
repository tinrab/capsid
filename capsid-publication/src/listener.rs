use std::{
    net::{SocketAddrV4, TcpListener},
    thread::{self, JoinHandle},
};

use capsid_core::thread::JoinExt as _;
use capsid_error::{Error, Result};
use capsid_model::PublishedPort;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::{net::TcpListener as TokioListener, runtime::Builder, task::JoinSet};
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

// Serves every bound port on its own task until one fails or all end.
pub(crate) async fn serve_ports<F, S>(
    listeners: Vec<(TcpListener, PublishedPort)>,
    mut serve: F,
) -> Result<()>
where
    F: FnMut(TokioListener, PublishedPort) -> S,
    S: Future<Output = Result<()>> + Send + 'static,
{
    let mut ports = JoinSet::new();
    for (listener, binding) in listeners {
        ports.spawn(serve(TokioListener::from_std(listener)?, binding));
    }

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
