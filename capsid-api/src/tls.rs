use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use axum::{Extension, Router, extract::ConnectInfo};
use capsid_client::Stream;
use capsid_core::{ErrorReport, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::Identity;
use capsid_model::time::UnixMillis;
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::{JoinHandle, JoinSet},
    time,
};
use tokio_rustls::{TlsAcceptor, server::TlsStream};
use tokio_util::sync::CancellationToken;

use crate::PeerSocket;

const MAX_CONNECTIONS: usize = 256;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

const HEADER_TIMEOUT: Duration = Duration::from_secs(30);

const IDENTITY_POLL: Duration = Duration::from_secs(1);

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
    connections: mpsc::Receiver<Connection>,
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
        let (sender, connections) = mpsc::channel(MAX_CONNECTIONS);
        let accepting = tokio::spawn(accept(listener, acceptor, sender));
        Ok(Self {
            connections,
            accepting,
        })
    }
}

async fn accept(listener: TcpListener, acceptor: TlsAcceptor, sender: mpsc::Sender<Connection>) {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                diagnostic::warning!("network API accept: {}", error.report());
                time::sleep(ACCEPT_BACKOFF).await;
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
            if let Ok(Ok(stream)) = time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await
            {
                let connection = Connection {
                    stream,
                    _permit: permit,
                };
                let _ = sender.send(connection).await;
            }
        });
    }
}

// Serves the API over the listener's connections until `stop`, then lets the
// open ones finish. Unlike `axum::serve`, a connection that sends no complete
// request head within `HEADER_TIMEOUT`, including an idle kept-alive one, is
// closed, so silent clients cannot hold every slot before authenticating.
pub(crate) async fn serve(mut listener: Listener, app: Router, stop: CancellationToken) {
    let mut connections = JoinSet::new();
    loop {
        let connection = tokio::select! {
            () = stop.cancelled() => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => continue,
            accepted = listener.connections.recv() => match accepted {
                Some(connection) => connection,
                None => break,
            },
        };
        let peer = PeerSocket::of(connection.stream.get_ref().0);
        connections.spawn(serve_connection(
            connection,
            app.clone(),
            peer,
            stop.clone(),
        ));
    }

    drop(listener);
    while connections.join_next().await.is_some() {}
}

// Serves one connection until it closes, or until `stop` and its request
// ends.
pub(crate) async fn serve_connection(
    stream: impl Stream + 'static,
    app: Router,
    peer: PeerSocket,
    stop: CancellationToken,
) {
    let service = TowerToHyperService::new(app.layer(Extension(ConnectInfo(peer))));
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT);
    let serving = builder
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades();
    tokio::pin!(serving);
    tokio::select! {
        _ = serving.as_mut() => return,
        () = stop.cancelled() => serving.as_mut().graceful_shutdown(),
    }

    // A client that drops mid-request is routine; nothing reports it.
    let _ = serving.await;
}

// Waits until this node holds the controller identity that signs the API
// certificate, which happens when it initializes or joins a cluster.
pub(crate) async fn identity(root: &StateRoot) -> Identity {
    loop {
        match Identity::load_if_present(root) {
            Ok(Some(identity)) => return identity,
            Ok(None) => {}
            Err(error) => {
                diagnostic::warning!("network API identity: {}", Error::from(error).report());
            }
        }

        time::sleep(IDENTITY_POLL).await;
    }
}
