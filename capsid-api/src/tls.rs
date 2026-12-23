use std::{net::SocketAddr, sync::Arc, time::Duration};

use axum::{Extension, Router, extract::ConnectInfo};
use capsid_client::Stream;
use capsid_core::{ErrorReport, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, net::Acceptor};
use capsid_identity::Identity;
use capsid_model::time::UnixMillis;
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use tokio::{net::TcpListener, sync::Semaphore, task::JoinSet, time};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

use crate::PeerSocket;

const MAX_CONNECTIONS: usize = 256;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

const HEADER_TIMEOUT: Duration = Duration::from_secs(30);

const IDENTITY_POLL_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) struct Listener {
    listener: TcpListener,

    tls: TlsAcceptor,
}

impl Listener {
    pub(crate) async fn bind(address: SocketAddr, identity: &Identity) -> Result<Self> {
        let config = capsid_identity::api_server(identity, UnixMillis::now())?;
        Ok(Self {
            listener: TcpListener::bind(address).await?,
            tls: TlsAcceptor::from(Arc::new(config)),
        })
    }
}

// Serves the API to the listener's connections until `stop`, then lets the
// open requests finish, which `net::serve_connections` would cut. Unlike
// `axum::serve`, a connection that sends no complete request head within
// `HEADER_TIMEOUT`, including an idle kept-alive one, is closed, so silent
// clients cannot hold every slot before authenticating.
pub(crate) async fn serve(listener: Listener, app: Router, stop: CancellationToken) {
    let Listener { listener, tls } = listener;
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut acceptor = Acceptor::new(listener, "network API");
    let mut connections = JoinSet::new();
    loop {
        let stream = tokio::select! {
            () = stop.cancelled() => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => continue,
            stream = acceptor.next() => stream,
        };
        // At the limit, a new connection is closed at once.
        let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
            continue;
        };
        let (tls, app, stop) = (tls.clone(), app.clone(), stop.clone());
        connections.spawn(async move {
            let _permit = permit;
            let peer = PeerSocket::of(&stream);
            let accepted = tokio::select! {
                () = stop.cancelled() => return,
                accepted = time::timeout(HANDSHAKE_TIMEOUT, tls.accept(stream)) => accepted,
            };
            if let Ok(Ok(stream)) = accepted {
                serve_connection(stream, app, peer, stop).await;
            }
        });
    }

    drop(acceptor);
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

        time::sleep(IDENTITY_POLL_INTERVAL).await;
    }
}
