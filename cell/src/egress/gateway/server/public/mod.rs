use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
};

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

use super::{
    Body, Listeners, MAX_CONNECTIONS, body, exchange, rejection, relay, request, response, server,
};
use crate::{
    egress::resolver::Resolver,
    error::{Error, Result},
    host::lock,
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
    let mut tasks = JoinSet::new();
    let result = loop {
        tokio::select! {
            () = stop.cancelled() => break Ok(()),
            Some(joined) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(error) = joined {
                    break Err(error.into());
                }
            }
            accepted = listeners.accept() => match accepted {
                Ok(stream) => {
                    while tasks.try_join_next().is_some() {}
                    if tasks.len() < MAX_CONNECTIONS {
                        tasks.spawn(connection(stream, Arc::clone(&resolver)));
                    }
                }
                Err(error) => break Err(error.into()),
            },
        }
    };
    drop(listeners);
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    result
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
        let _ = relay(TokioIo::new(upgraded), upstream).await;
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
