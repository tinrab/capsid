use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
};

use capsid_host::{lock, net};
use hyper::{
    Method, Request, Response, StatusCode,
    body::Incoming,
    service::service_fn,
    upgrade::{self, OnUpgrade},
};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use crate::{
    error::{Error, Result},
    gateway::server::{
        Body, Listeners, MAX_CONNECTIONS, TUNNEL_DRAIN, body, exchange, rejection, request,
        response, server,
    },
    resolver::Resolver,
};

type Tunnel = Mutex<Option<(OnUpgrade, TcpStream)>>;

// Public egress without accounting: the same request checks and destination
// protection as `serve`, with no grant, reservation, or byte metering.
pub async fn serve_public(
    listeners: Listeners,
    resolver: Resolver,
    stop: CancellationToken,
) -> Result<()> {
    let resolver = Arc::new(resolver);
    Ok(net::serve_connections(
        listeners,
        MAX_CONNECTIONS,
        stop,
        "public egress connection failed",
        move |stream| {
            let resolver = Arc::clone(&resolver);
            async move {
                connection(stream, resolver).await;
                Ok::<_, Error>(())
            }
        },
    )
    .await?)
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
    let served = server()
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await;
    lock(&drivers).abort_all();
    let tunnel = lock(&tunnel).take();
    if let (Ok(()), Some((upgrade, upstream))) = (served, tunnel)
        && let Ok(upgraded) = upgrade.await
    {
        let _ = net::relay_with_drain(TokioIo::new(upgraded), upstream, TUNNEL_DRAIN).await;
    }
}

async fn forward(
    mut request: Request<Incoming>,
    resolver: &Resolver,
    tunnel: &Tunnel,
    drivers: &Mutex<JoinSet<()>>,
) -> Result<Response<Body>> {
    if request.uri().scheme().is_none() && request.method() != Method::CONNECT {
        return Err(Error::invalid("public egress has no broker routes"));
    }

    let prepared = request::prepare(request.method(), request.uri(), request.headers())?;
    let upstream = resolver
        .resolve(&prepared.destination)
        .await?
        .connect()
        .await?;
    if prepared.tunnel {
        *lock(tunnel) = Some((upgrade::on(&mut request), upstream));
        return Ok(response(StatusCode::OK, ""));
    }

    let upstream = exchange(drivers, Box::new(upstream), request, prepared).await?;
    Ok(upstream.map(|incoming| body(incoming, None)))
}

#[cfg(test)]
mod tests;
