//! Public egress for a guest without a network: an explicit HTTP/CONNECT proxy
//! to any destination the protected resolver allows, without per-request grants.

use std::{
    convert::Infallible,
    future, io,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::http::{Method, Request, Response, StatusCode};
use hyper::{
    body::Incoming,
    client::conn::http1::Builder as ClientBuilder,
    server::conn::http1::Builder as ServerBuilder,
    service::service_fn,
    upgrade::{self, OnUpgrade},
};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use super::{Body, Listeners, MAX_CONNECTIONS, body, lock, rejection, relay, request, response};
use crate::egress::resolver::Resolver;

#[cfg(test)]
mod tests;

type Tunnel = Mutex<Option<(OnUpgrade, TcpStream)>>;

/// Serve public egress until `stop`. Destinations are checked only by the
/// resolver and the network owner's firewall, as for a VM's direct traffic.
pub async fn serve_public(
    listeners: Listeners,
    resolver: Resolver,
    stop: CancellationToken,
) -> io::Result<()> {
    let resolver = Arc::new(resolver);
    let Listeners { tcp, unix, .. } = listeners;
    let accept_unix = async || match &unix {
        Some(listener) => listener.accept().await.map(|(stream, _)| stream),
        None => future::pending().await,
    };
    let mut tasks = JoinSet::new();
    let result = loop {
        tokio::select! {
            _ = stop.cancelled() => break Ok(()),
            Some(joined) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(error) = joined { break Err(io::Error::other(error)); }
            }
            accepted = tcp.accept() => match accepted {
                Ok((stream, _)) => admit(&mut tasks, stream, &resolver),
                Err(error) => break Err(error),
            },
            accepted = accept_unix() => match accepted {
                Ok(stream) => admit(&mut tasks, stream, &resolver),
                Err(error) => break Err(error),
            },
        }
    };
    drop((tcp, unix));
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    result
}

fn admit<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    tasks: &mut JoinSet<()>,
    stream: S,
    resolver: &Arc<Resolver>,
) {
    while tasks.try_join_next().is_some() {}
    if tasks.len() < MAX_CONNECTIONS {
        tasks.spawn(connection(stream, Arc::clone(resolver)));
    }
}

async fn connection<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    stream: S,
    resolver: Arc<Resolver>,
) {
    let tunnel = Arc::new(Tunnel::default());
    let drivers = Arc::new(Mutex::new(JoinSet::new()));
    let service = service_fn({
        let tunnel = Arc::clone(&tunnel);
        let drivers = Arc::clone(&drivers);
        move |request| {
            let resolver = Arc::clone(&resolver);
            let tunnel = Arc::clone(&tunnel);
            let drivers = Arc::clone(&drivers);
            async move {
                Ok::<_, Infallible>(
                    forward(request, &resolver, &tunnel, &drivers)
                        .await
                        .unwrap_or_else(|error| rejection(&error)),
                )
            }
        }
    });
    let served = ServerBuilder::new()
        .keep_alive(false)
        .max_headers(64)
        .max_buf_size(32 * 1024)
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(5))
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await;
    if let Ok(mut drivers) = drivers.lock() {
        drivers.abort_all();
    }
    let tunnel = tunnel.lock().ok().and_then(|mut tunnel| tunnel.take());
    if let (Ok(()), Some((upgrade, upstream))) = (served, tunnel)
        && let Ok(upgraded) = upgrade.await
    {
        let _ = relay(TokioIo::new(upgraded), upstream).await;
    }
}

async fn forward(
    mut request: Request<Incoming>,
    resolver: &Resolver,
    tunnel: &Tunnel,
    drivers: &Mutex<JoinSet<()>>,
) -> io::Result<Response<Body>> {
    if request.uri().scheme().is_none() && request.method() != Method::CONNECT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "public egress has no broker routes",
        ));
    }
    let prepared = request::prepare(request.method(), request.uri(), request.headers())?;
    let upstream = resolver
        .resolve(&prepared.destination)
        .await?
        .connect()
        .await?;
    if prepared.tunnel {
        *lock(tunnel)? = Some((upgrade::on(&mut request), upstream));
        return Ok(response(StatusCode::OK, ""));
    }
    let (mut sender, connection) = ClientBuilder::new()
        .max_headers(64)
        .max_buf_size(32 * 1024)
        .handshake(TokioIo::new(upstream))
        .await
        .map_err(|_| io::Error::other("upstream HTTP handshake failed"))?;
    lock(drivers)?.spawn(async move {
        let _ = connection.await;
    });
    *request.uri_mut() = prepared.origin;
    *request.headers_mut() = prepared.headers;
    let upstream = sender
        .send_request(request.map(|incoming| body(incoming, None)))
        .await
        .map_err(|_| io::Error::other("upstream request failed"))?;
    if upstream.status() == StatusCode::SWITCHING_PROTOCOLS {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "upstream upgrades unsupported",
        ));
    }
    let (mut parts, incoming) = upstream.into_parts();
    request::strip_hop(&mut parts.headers)?;
    Ok(Response::from_parts(parts, body(incoming, None)))
}
