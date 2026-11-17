use std::{
    io,
    net::{SocketAddrV4, TcpListener},
    thread::{self, JoinHandle},
};

use cell_protocol::ErrorReport;
use socket2::{Domain, Protocol, Socket, Type};
use tokio_util::sync::CancellationToken;

use crate::{
    domain::PublishedPort,
    error::{Error, Result},
};

const BACKLOG: i32 = 128;

// Binds a published host port, ready to hand to a Tokio runtime.
pub(crate) fn bind(port: &PublishedPort) -> Result<TcpListener> {
    let address = SocketAddrV4::new(port.bind_address, port.host_port.get());
    let socket = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    socket.bind(&address.into()).map_err(|error| {
        Error::from(io::Error::new(
            error.kind(),
            format!("cannot publish TCP {address}: {}", error.report()),
        ))
    })?;
    socket.listen(BACKLOG)?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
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
            tokio::runtime::Builder::new_current_thread()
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
            thread
                .join()
                .map_err(|_| Error::internal(format!("{} panicked", self.name)))??;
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
