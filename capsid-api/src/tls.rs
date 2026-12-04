use std::{
    io,
    net::SocketAddr,
    os::fd::AsFd,
    path::Path,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use capsid_error::{Error, Result};
use capsid_host::diagnostic;
use capsid_identity::Identity;
use capsid_model::time::UnixMillis;
use capsid_protocol::ErrorReport;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::JoinHandle,
};
use tokio_rustls::{TlsAcceptor, server::TlsStream};

use crate::PeerSocket;

const MAX_CONNECTIONS: usize = 256;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

const IDENTITY_POLL: Duration = Duration::from_secs(2);

// A failing accept, such as one out of descriptors, waits this long before
// the next instead of spinning.
const ACCEPT_BACKOFF: Duration = Duration::from_secs(1);

// A TLS connection that holds its slot until it closes.
pub(crate) struct Connection {
    stream: TlsStream<TcpStream>,
    _permit: OwnedSemaphorePermit,
}

impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(context, buffer)
    }
}

impl AsyncWrite for Connection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(context, buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }
}

// Accepts TCP connections and finishes their TLS handshakes off the accept
// loop, so a slow client cannot hold up the others.
pub(crate) struct Listener {
    address: SocketAddr,
    connections: mpsc::Receiver<(Connection, SocketAddr)>,
    accepting: JoinHandle<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

impl Listener {
    pub(crate) async fn bind(address: SocketAddr, identity: &Identity) -> Result<Self> {
        let config = capsid_identity::api_server(identity, UnixMillis::now())?;
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        let (sender, connections) = mpsc::channel(MAX_CONNECTIONS);
        let accepting = tokio::spawn(accept(listener, acceptor, sender));
        Ok(Self {
            address,
            connections,
            accepting,
        })
    }
}

async fn accept(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    sender: mpsc::Sender<(Connection, SocketAddr)>,
) {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                diagnostic::warning!("network API accept: {}", error.report());
                tokio::time::sleep(ACCEPT_BACKOFF).await;
                continue;
            }
        };
        // At the limit, a new connection is closed at once.
        let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
            continue;
        };
        let acceptor = acceptor.clone();
        let sender = sender.clone();
        tokio::spawn(async move {
            if let Ok(Ok(stream)) =
                tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await
            {
                let connection = Connection {
                    stream,
                    _permit: permit,
                };
                let _ = sender.send((connection, peer)).await;
            }
        });
    }
}

impl axum::serve::Listener for Listener {
    type Io = Connection;

    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Connection, SocketAddr) {
        match self.connections.recv().await {
            Some(accepted) => accepted,
            // The accept task ends only when the listener drops.
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.address)
    }
}

impl axum::extract::connect_info::Connected<axum::serve::IncomingStream<'_, Listener>>
    for PeerSocket
{
    fn connect_info(stream: axum::serve::IncomingStream<'_, Listener>) -> Self {
        let socket = stream.io().stream.get_ref().0;
        Self(socket.as_fd().try_clone_to_owned().ok().map(Arc::new))
    }
}

// Waits until this node holds the controller identity that signs the API
// certificate, which happens when it initializes or joins a cluster.
pub(crate) async fn identity(root: &Path) -> Identity {
    loop {
        match Identity::load_if_present(root) {
            Ok(Some(identity)) => return identity,
            Ok(None) => {}
            Err(error) => {
                diagnostic::warning!("network API identity: {}", Error::from(error).report());
            }
        }

        tokio::time::sleep(IDENTITY_POLL).await;
    }
}
