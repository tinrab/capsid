//! One request per connection; connection drivers and tunnels have a single owner.

use std::{
    collections::BTreeMap,
    convert::Infallible,
    io, mem,
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    body::Bytes,
    http::{HeaderValue, Request, Response, StatusCode},
};
use futures_util::stream;
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    body::{Body as _, Incoming},
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, ReadBuf},
    net::{TcpListener, TcpStream, UnixListener},
    sync::watch,
    task::JoinSet,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use super::{Authority, Metered, broker, request};
use crate::{
    client::Attachment,
    domain::RequestId,
    egress::{
        access::BrokerRoute,
        grants::{Action, Grant, OperationState, Outcome, Reply, State, Target},
        resolver::Resolver,
    },
    error::BoundaryError,
};

type Body = UnsyncBoxBody<Bytes, io::Error>;
const MAX_CONNECTIONS: usize = 64;

struct Upstreams {
    resolver: Resolver,
    brokers: BTreeMap<String, BrokerRoute>,
    tls: Option<tokio_rustls::TlsConnector>,
    /// The proxy address the guest uses, which broker requests name as host.
    proxy: String,
}

/// Where guests reach the gateway.
pub struct Listeners {
    /// The gateway address inside the attempt's network namespace.
    pub tcp: TcpListener,
    /// A container's channel socket, for guests without a network.
    pub unix: Option<UnixListener>,
    /// The proxy address the guest uses.
    pub proxy: String,
}

mod public;
pub use public::serve_public;

#[cfg(test)]
mod tests;

#[derive(Clone)]
struct Pending {
    id: RequestId,
    target: Target,
    complete: bool,
}

fn lock<T>(mutex: &Mutex<T>) -> io::Result<MutexGuard<'_, T>> {
    mutex
        .lock()
        .map_err(|_| io::Error::other("gateway owner state unavailable"))
}

async fn cleanup<A: Authority>(authority: &A, pending: &Pending) -> io::Result<()> {
    let action = if pending.complete {
        Action::Close {
            id: pending.id,
            outcome: Outcome::Completed,
        }
    } else {
        Action::Cancel {
            id: pending.id,
            target: pending.target.clone(),
        }
    };
    let response = tokio::time::timeout(super::AUTHORITY_TIMEOUT, authority.request(action))
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "gateway cleanup authority unavailable",
            )
        })??;
    if !matches!(response.response.reply, Reply::Reservation(ref reservation)
        if reservation.id == pending.id && reservation.target == pending.target
            && matches!(reservation.state, OperationState::Closed { .. }))
    {
        return Err(io::Error::other("gateway cleanup acknowledgement missing"));
    }
    Ok(())
}

/// Serve a source-scoped explicit HTTP/CONNECT proxy. The network owner supplies
/// the protected resolver, enforces guest routing, and observes helper termination.
/// Shutdown collects all HTTP drivers and tunnels before acknowledging cleanup.
pub async fn serve<A: Authority>(
    listeners: Listeners,
    resolver: Resolver,
    authority: Arc<A>,
    stop: CancellationToken,
) -> io::Result<()> {
    let initial = authority.request(Action::Snapshot).await?;
    let Reply::Snapshot(snapshot) = &initial.response.reply else {
        return Err(io::Error::other("gateway snapshot missing"));
    };
    snapshot.policy.validate()?;
    if snapshot.grant.state != State::Active {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "gateway grant is revoked",
        ));
    }
    let deadline = initial.deadline(snapshot.grant.deadline_millis)?;
    let grant = snapshot.grant.clone();
    let pending = Arc::new(Mutex::new(Vec::<Pending>::new()));
    let upstreams = Arc::new(Upstreams {
        resolver,
        tls: if snapshot.brokers.is_empty() {
            None
        } else {
            Some(broker::connector()?)
        },
        brokers: snapshot.brokers.clone(),
        proxy: listeners.proxy,
    });
    let Listeners { tcp, unix, .. } = listeners;
    let accept_unix = async || match &unix {
        Some(listener) => listener.accept().await.map(|(stream, _)| stream),
        None => std::future::pending().await,
    };
    let (available, alive) = watch::channel(true);
    let monitor = monitor(Arc::clone(&authority), grant, deadline, available);
    let collecting = collect_cleanup(Arc::clone(&authority), Arc::clone(&pending));
    let ending = CancellationToken::new();
    let mut tasks = JoinSet::new();
    let mut result = {
        tokio::pin!(monitor, collecting);
        async {
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            result = &mut monitor => { result?; break; },
            result = &mut collecting => { result?; break; },
            Some(result) = tasks.join_next(), if !tasks.is_empty() => { result.map_err(io::Error::other)??; },
            accepted = tcp.accept() => {
                let (stream, _) = accepted?;
                // Reaping happens before admission even if accept and completion
                // became ready together. Pending cleanup also retains capacity.
                while let Some(result) = tasks.try_join_next() { result.map_err(io::Error::other)??; }
                if tasks.len() >= MAX_CONNECTIONS || !lock(&pending)?.is_empty() { drop(stream); continue; }
                tasks.spawn(connection(stream, Arc::clone(&upstreams), Arc::clone(&authority), alive.clone(), ending.clone(), Arc::clone(&pending)));
            }
            accepted = accept_unix() => {
                let stream = accepted?;
                while let Some(result) = tasks.try_join_next() { result.map_err(io::Error::other)??; }
                if tasks.len() >= MAX_CONNECTIONS || !lock(&pending)?.is_empty() { drop(stream); continue; }
                tasks.spawn(connection(stream, Arc::clone(&upstreams), Arc::clone(&authority), alive.clone(), ending.clone(), Arc::clone(&pending)));
            }
        }
    }
    Ok::<_, io::Error>(())
    }.await
    };
    ending.cancel();
    drop((tcp, unix));
    while let Some(joined) = tasks.join_next().await {
        let finished = joined.map_err(io::Error::other).and_then(|value| value);
        if finished.is_err() && result.is_ok() {
            result = finished;
        }
    }
    if !lock(&pending)?.is_empty() {
        return Err(io::Error::other(
            "gateway handler cleanup remains unacknowledged",
        ));
    }
    result
}

async fn monitor<A: Authority>(
    authority: Arc<A>,
    expected: Grant,
    mut deadline: Instant,
    available: watch::Sender<bool>,
) -> io::Result<()> {
    let mut delay = Duration::from_millis(250);
    loop {
        tokio::time::sleep(delay).await;
        let renewing = deadline.saturating_duration_since(Instant::now()) < Duration::from_secs(1);
        let action = if renewing {
            Action::Renew {
                request_id: RequestId::new(),
            }
        } else {
            Action::Check
        };
        let limit = if *available.borrow() {
            deadline.min(Instant::now() + super::AUTHORITY_TIMEOUT)
        } else {
            Instant::now() + super::AUTHORITY_TIMEOUT
        };
        let reply = tokio::time::timeout_at(limit, authority.request(action)).await;
        let update = reply.ok().and_then(Result::ok).and_then(|reply| {
            let Reply::Grant(grant) = &reply.response.reply else {
                return None;
            };
            if grant.id != expected.id
                || grant.scope != expected.scope
                || grant.policy != expected.policy
                || grant.state != State::Active
            {
                return None;
            }
            reply.deadline(grant.deadline_millis).ok()
        });
        if let Some(next) = update {
            deadline = next;
            available.send_if_modified(|value| {
                let changed = !*value;
                *value = true;
                changed
            });
            delay = Duration::from_millis(250);
        } else {
            available.send_if_modified(|value| {
                let changed = *value;
                *value = false;
                changed
            });
            delay = (delay * 2).min(Duration::from_secs(30));
        }
    }
}

// Cleanup remains authorized after revocation or expiry. Poll it independently
// so rejected grant checks cannot strand slots, and slow cleanup cannot delay
// revocation of other active streams. The serving future owns both loops.
async fn collect_cleanup<A: Authority>(
    authority: Arc<A>,
    pending: Arc<Mutex<Vec<Pending>>>,
) -> io::Result<()> {
    let mut delay = Duration::from_millis(250);
    loop {
        tokio::time::sleep(delay).await;
        let next = lock(&pending)?.first().cloned();
        let Some(next) = next else {
            delay = Duration::from_millis(250);
            continue;
        };
        if cleanup(authority.as_ref(), &next).await.is_ok() {
            lock(&pending)?.retain(|entry| entry.id != next.id);
            delay = Duration::ZERO;
        } else {
            delay = (delay.max(Duration::from_millis(250)) * 2).min(super::AUTHORITY_TIMEOUT);
        }
    }
}

#[derive(Clone, Copy)]
struct Bound {
    deadline: Instant,
    idle: Duration,
}

struct Tunnel<A> {
    upgrade: hyper::upgrade::OnUpgrade,
    upstream: Metered<TcpStream, A>,
}

struct Owner<A> {
    authority: Arc<A>,
    upstreams: Arc<Upstreams>,
    alive: watch::Receiver<bool>,
    operation: Mutex<Option<Pending>>,
    drivers: Mutex<JoinSet<io::Result<()>>>,
    tunnel: Mutex<Option<Tunnel<A>>>,
    bound: watch::Sender<Option<Bound>>,
    activity: watch::Sender<Instant>,
    complete: Arc<AtomicBool>,
}

fn response(status: StatusCode, message: &'static str) -> Response<Body> {
    let mut response = Response::new(
        Full::new(Bytes::from_static(message.as_bytes()))
            .map_err(|never| match never {})
            .boxed_unsync(),
    );
    *response.status_mut() = status;
    response
}

fn rejection(error: &io::Error) -> Response<Body> {
    use crate::error::Category;
    let (status, code) = match Category::from_io(error) {
        Category::InvalidInput => (StatusCode::BAD_REQUEST, "invalid_request"),
        Category::PermissionDenied | Category::Conflict => (StatusCode::FORBIDDEN, "policy_denied"),
        Category::QuotaExceeded => (StatusCode::TOO_MANY_REQUESTS, "quota_exceeded"),
        Category::Busy => (StatusCode::SERVICE_UNAVAILABLE, "authority_unavailable"),
        Category::TimedOut => (StatusCode::GATEWAY_TIMEOUT, "operation_timeout"),
        _ => (StatusCode::BAD_GATEWAY, "upstream_or_authority_failure"),
    };
    let mut response = response(
        status,
        "gateway request denied or upstream outcome uncertain",
    );
    response
        .headers_mut()
        .insert("x-cell-egress-error", HeaderValue::from_static(code));
    response
}

fn body(body: Incoming, complete: Option<Arc<AtomicBool>>) -> Body {
    if body.is_end_stream()
        && let Some(complete) = &complete
    {
        complete.store(true, Ordering::Release);
    }
    let frames = stream::unfold((body, complete), |(mut body, complete)| async move {
        loop {
            match body.frame().await {
                Some(Ok(frame)) if frame.is_trailers() => continue,
                Some(frame) => {
                    // Hyper may stop polling once Content-Length is satisfied.
                    // Observing the final frame must not require another poll.
                    if frame.is_ok()
                        && body.is_end_stream()
                        && let Some(complete) = &complete
                    {
                        complete.store(true, Ordering::Release);
                    }
                    return Some((
                        frame.map_err(|_| io::Error::other("gateway HTTP body interrupted")),
                        (body, complete),
                    ));
                }
                None => {
                    if let Some(complete) = complete {
                        complete.store(true, Ordering::Release);
                    }
                    return None;
                }
            }
        }
    });
    StreamBody::new(frames).boxed_unsync()
}

impl<A: Authority> Owner<A> {
    async fn forward(&self, mut request: Request<Incoming>) -> io::Result<Response<Body>> {
        if !*self.alive.borrow() {
            return Ok(response(
                StatusCode::SERVICE_UNAVAILABLE,
                "gateway authority unavailable",
            ));
        }
        let mut prepared = if request.uri().scheme().is_none()
            && request.method() != axum::http::Method::CONNECT
        {
            request::prepare_broker(
                request.method(),
                request.uri(),
                request.headers(),
                &self.upstreams.brokers,
                &self.upstreams.proxy,
            )?
        } else {
            request::prepare(request.method(), request.uri(), request.headers())?
        };
        let id = RequestId::new();
        *lock(&self.operation)? = Some(Pending {
            id,
            target: prepared.target.clone(),
            complete: false,
        });
        let accepted = match self
            .authority
            .request(Action::Reserve {
                id,
                target: prepared.target.clone(),
            })
            .await
        {
            Ok(accepted) => accepted,
            Err(error) => {
                if matches!(
                    crate::error::Category::from_io(&error),
                    crate::error::Category::PermissionDenied
                        | crate::error::Category::Conflict
                        | crate::error::Category::QuotaExceeded
                        | crate::error::Category::InvalidInput
                        | crate::error::Category::NotFound
                ) {
                    *lock(&self.operation)? = None;
                }
                return Err(error);
            }
        };
        let Reply::Reservation(reservation) = &accepted.response.reply else {
            return Err(io::Error::other("gateway admission response missing"));
        };
        if reservation.id != id
            || reservation.target != prepared.target
            || reservation.state != OperationState::Admitted
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "gateway operation cannot be replayed",
            ));
        }
        let deadline = accepted.deadline(reservation.deadline_millis)?;
        self.bound.send_replace(Some(Bound {
            deadline,
            idle: Duration::from_secs(u64::from(reservation.idle_seconds)),
        }));
        let credential = if prepared.broker.is_some() {
            Some(
                tokio::time::timeout(super::AUTHORITY_TIMEOUT, self.authority.credential(id))
                    .await
                    .map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::TimedOut,
                            "broker credential authority timed out",
                        )
                    })??,
            )
        } else {
            None
        };
        let resolved = self
            .upstreams
            .resolver
            .resolve(&prepared.destination)
            .await?;
        let socket = resolved.connect().await?;
        let dispatched = self.authority.request(Action::Dispatch { id }).await?;
        let Reply::Reservation(reservation) = &dispatched.response.reply else {
            return Err(io::Error::other("gateway dispatch response missing"));
        };
        if reservation.id != id || reservation.target != prepared.target {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "gateway dispatch binding mismatch",
            ));
        }
        let upstream = Metered::new(
            socket,
            Arc::clone(&self.authority),
            reservation,
            deadline.min(dispatched.deadline(reservation.deadline_millis)?),
            self.activity.clone(),
        )?;
        if prepared.tunnel {
            let upgrade = hyper::upgrade::on(&mut request);
            *lock(&self.tunnel)? = Some(Tunnel { upgrade, upstream });
            return Ok(response(StatusCode::OK, ""));
        }
        let upstream: Attachment = if let Some(route) = &prepared.broker {
            let connector = self
                .upstreams
                .tls
                .as_ref()
                .ok_or_else(|| io::Error::other("broker TLS unavailable"))?;
            let socket = broker::connect(connector, route, upstream).await?;
            broker::inject(
                &mut prepared.headers,
                route,
                credential.ok_or_else(|| io::Error::other("broker credential unavailable"))?,
            )?;
            Box::new(socket)
        } else {
            Box::new(upstream)
        };
        let (mut sender, connection) = hyper::client::conn::http1::Builder::new()
            .max_headers(64)
            .max_buf_size(32 * 1024)
            .handshake(TokioIo::new(upstream))
            .await
            .map_err(|_| io::Error::other("upstream HTTP handshake failed"))?;
        lock(&self.drivers)?.spawn(async move {
            connection
                .await
                .map_err(|_| io::Error::other("upstream HTTP driver ended"))
        });
        *request.uri_mut() = prepared.origin;
        *request.headers_mut() = prepared.headers;
        let request = request.map(|incoming| body(incoming, None));
        let upstream = sender.send_request(request).await.map_err(|error| {
            match crate::error::Category::retained(&error) {
                Some(category) => {
                    BoundaryError::new(category, "upstream request outcome uncertain").into_io()
                }
                None => io::Error::other("upstream request outcome uncertain"),
            }
        })?;
        drop(sender);
        if upstream.status() == StatusCode::SWITCHING_PROTOCOLS {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "upstream upgrades unsupported",
            ));
        }
        let (mut parts, incoming) = upstream.into_parts();
        request::strip_hop(&mut parts.headers)?;
        if let Some(route) = &prepared.broker {
            parts.headers = broker::response_headers(&parts.headers, route);
        }
        Ok(Response::from_parts(
            parts,
            body(incoming, Some(Arc::clone(&self.complete))),
        ))
    }
}

async fn guard(
    mut bound: watch::Receiver<Option<Bound>>,
    mut activity: watch::Receiver<Instant>,
    mut alive: watch::Receiver<bool>,
) {
    let initial = Instant::now() + Duration::from_secs(5);
    loop {
        let accepted = *bound.borrow();
        if accepted.is_some() && !*alive.borrow() {
            return;
        }
        let deadline = accepted.map_or(initial, |bound| {
            bound.deadline.min(*activity.borrow() + bound.idle)
        });
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => return,
            result = bound.changed() => if result.is_err() { return; },
            result = activity.changed() => if result.is_err() { return; },
            result = alive.changed() => if result.is_err() { return; },
        }
    }
}

async fn connection<A: Authority, S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    stream: S,
    upstreams: Arc<Upstreams>,
    authority: Arc<A>,
    alive: watch::Receiver<bool>,
    stop: CancellationToken,
    pending: Arc<Mutex<Vec<Pending>>>,
) -> io::Result<()> {
    let (bound, bound_rx) = watch::channel(None);
    let (activity, activity_rx) = watch::channel(Instant::now());
    let owner = Arc::new(Owner {
        authority,
        upstreams,
        alive: alive.clone(),
        operation: Mutex::new(None),
        drivers: Mutex::new(JoinSet::new()),
        tunnel: Mutex::new(None),
        bound,
        activity: activity.clone(),
        complete: Arc::new(AtomicBool::new(false)),
    });
    let service_owner = Arc::clone(&owner);
    let service = service_fn(move |request| {
        let owner = Arc::clone(&service_owner);
        async move {
            Ok::<_, Infallible>(match owner.forward(request).await {
                Ok(reply) => reply,
                Err(error) => rejection(&error),
            })
        }
    });
    let serving = async {
        hyper::server::conn::http1::Builder::new()
            .keep_alive(false)
            .max_headers(64)
            .max_buf_size(32 * 1024)
            .timer(TokioTimer::new())
            .header_read_timeout(Duration::from_secs(5))
            .serve_connection(
                TokioIo::new(Observed {
                    inner: stream,
                    activity,
                }),
                service,
            )
            .with_upgrades()
            .await
            .map_err(|_| io::Error::other("guest HTTP connection ended"))?;
        let tunnel = lock(&owner.tunnel)?.take();
        if let Some(tunnel) = tunnel {
            let upgraded = tunnel
                .upgrade
                .await
                .map_err(|_| io::Error::other("guest CONNECT upgrade failed"))?;
            relay(TokioIo::new(upgraded), tunnel.upstream).await?;
            owner.complete.store(true, Ordering::Release);
        }
        Ok::<_, io::Error>(())
    };
    {
        tokio::pin!(serving);
        tokio::select! { _ = &mut serving => {}, _ = guard(bound_rx, activity_rx, alive) => {}, _ = stop.cancelled() => {} }
    }
    let mut drivers = mem::take(&mut *lock(&owner.drivers)?);
    drivers.abort_all();
    while drivers.join_next().await.is_some() {}
    drop(lock(&owner.tunnel)?.take());
    let operation = lock(&owner.operation)?.take();
    if let Some(mut operation) = operation {
        operation.complete = owner.complete.load(Ordering::Acquire);
        if cleanup(owner.authority.as_ref(), &operation).await.is_err() {
            lock(&pending)?.push(operation);
        }
    }
    Ok(())
}

async fn relay<S: AsyncRead + AsyncWrite + Unpin, T: AsyncRead + AsyncWrite + Unpin>(
    mut guest: S,
    mut upstream: T,
) -> io::Result<()> {
    let (mut read_guest, mut write_guest) = tokio::io::split(&mut guest);
    let (mut read_upstream, mut write_upstream) = tokio::io::split(&mut upstream);
    let outbound = async {
        tokio::io::copy(&mut read_guest, &mut write_upstream).await?;
        write_upstream.shutdown().await
    };
    let inbound = async {
        tokio::io::copy(&mut read_upstream, &mut write_guest).await?;
        write_guest.shutdown().await
    };
    tokio::pin!(outbound, inbound);
    tokio::select! {
        result = &mut outbound => { result?; tokio::time::timeout(Duration::from_secs(1), &mut inbound).await.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "tunnel drain deadline expired"))??; },
        result = &mut inbound => { result?; tokio::time::timeout(Duration::from_secs(1), &mut outbound).await.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "tunnel drain deadline expired"))??; },
    }
    Ok(())
}

struct Observed<S> {
    inner: S,
    activity: watch::Sender<Instant>,
}
impl<S: AsyncRead + Unpin> AsyncRead for Observed<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = bytes.filled().len();
        let result = Pin::new(&mut this.inner).poll_read(cx, bytes);
        if bytes.filled().len() > before {
            this.activity.send_replace(Instant::now());
        }
        result
    }
}
impl<S: AsyncWrite + Unpin> AsyncWrite for Observed<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let result = Pin::new(&mut this.inner).poll_write(cx, bytes);
        if matches!(result, Poll::Ready(Ok(length)) if length > 0) {
            this.activity.send_replace(Instant::now());
        }
        result
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}
