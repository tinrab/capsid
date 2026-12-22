use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
};

use capsid_core::sync::lock;
use capsid_host::net::{self, body::Body};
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
        Handling, Listener, MAX_CONNECTIONS, TUNNEL_DRAIN_GRACE, exchange, finish_drivers,
        rejection, request, response, server, without_trailers,
    },
    resolver::Resolver,
};

type Tunnel = Mutex<Option<(OnUpgrade, TcpStream)>>;

// Public egress without accounting: the same request checks and destination
// protection as `serve`, with no grant, reservation, or byte metering.
pub async fn serve_public(
    listener: Listener,
    resolver: Resolver,
    stop: CancellationToken,
) -> Result<()> {
    let resolver = Arc::new(resolver);
    net::serve_connections(
        listener,
        MAX_CONNECTIONS,
        stop,
        "public egress connection failed",
        move |stream| {
            let resolver = Arc::clone(&resolver);
            async move { connection(stream, resolver).await }
        },
    )
    .await;
    Ok(())
}

async fn connection<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    stream: S,
    resolver: Arc<Resolver>,
) -> Result<()> {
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
        .await
        .map_err(|error| Error::internal("guest HTTP connection ended").with_source(error));
    let drained = finish_drivers(&drivers).await;
    let tunnel = lock(&tunnel).take();
    served?;
    drained?;
    if let Some((upgrade, upstream)) = tunnel {
        let upgraded = upgrade
            .await
            .map_err(|error| Error::internal("guest CONNECT upgrade failed").with_source(error))?;
        net::relay_with_drain(TokioIo::new(upgraded), upstream, TUNNEL_DRAIN_GRACE).await?;
    }
    Ok(())
}

async fn forward(
    mut request: Request<Incoming>,
    resolver: &Resolver,
    tunnel: &Tunnel,
    drivers: &Mutex<JoinSet<Result<()>>>,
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
    if prepared.handling == Handling::Tunnel {
        *lock(tunnel) = Some((upgrade::on(&mut request), upstream));
        return Ok(response(StatusCode::OK, ""));
    }

    let reply = exchange(
        drivers,
        Box::new(upstream),
        request,
        prepared.origin,
        prepared.headers,
    )
    .await?;
    Ok(reply.map(|incoming| without_trailers(incoming, None)))
}

#[cfg(test)]
mod tests;
