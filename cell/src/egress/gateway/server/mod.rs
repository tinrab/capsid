mod public;

use std::{
    collections::BTreeMap,
    convert::Infallible,
    future, io, mem,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use futures_util::stream;
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    Request, Response, StatusCode,
    body::{Body as _, Bytes, Incoming},
    client::conn::http1::Builder as ClientBuilder,
    header::{HeaderMap, HeaderValue},
    server::conn::http1::Builder as ServerBuilder,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
pub use public::serve_public;
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, ReadBuf},
    net::{TcpListener, TcpStream, UnixListener},
    sync::watch,
    task::JoinSet,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use super::{AUTHORITY_TIMEOUT, Authority, Metered, broker, request};
use crate::{
    client::Attachment,
    domain::RequestId,
    egress::{
        access::BrokerRoute,
        grants::{Action, Grant, OperationState, Outcome, Reply, State, Target},
        resolver::Resolver,
    },
    error::{Category, Error, Result},
    host::{self, lock},
    secrets::Value,
};

type Body = UnsyncBoxBody<Bytes, io::Error>;

const MAX_CONNECTIONS: usize = 64;
const MAX_HEADERS: usize = 64;
const MAX_BUFFER_BYTES: usize = 32 * 1024;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);
const FIRST_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(250);
const MAX_MONITOR_DELAY: Duration = Duration::from_secs(30);
const RENEW_MARGIN: Duration = Duration::from_secs(1);
const TUNNEL_DRAIN: Duration = Duration::from_secs(1);
const ERROR_HEADER: &str = "x-cell-egress-error";

struct Upstreams {
    resolver: Resolver,
    brokers: BTreeMap<String, BrokerRoute>,
    tls: Option<tokio_rustls::TlsConnector>,

    proxy: String,
}

pub struct Listeners {
    pub tcp: TcpListener,

    pub unix: Option<UnixListener>,

    pub proxy: String,
}

impl Listeners {
    async fn accept(&self) -> io::Result<Attachment> {
        let unix = async {
            match &self.unix {
                Some(listener) => listener.accept().await.map(|(stream, _)| stream),
                None => future::pending().await,
            }
        };
        tokio::select! {
            accepted = self.tcp.accept() => Ok(Box::new(accepted?.0)),
            accepted = unix => Ok(Box::new(accepted?)),
        }
    }
}

#[derive(Clone)]
struct Pending {
    id: RequestId,
    target: Target,
    complete: bool,
}

// What the guest sees when the gateway refuses or loses a request.
#[derive(Clone, Copy)]
enum Rejection {
    InvalidRequest,
    PolicyDenied,
    QuotaExceeded,
    AuthorityUnavailable,
    OperationTimeout,
    UpstreamOrAuthorityFailure,
}

impl Rejection {
    fn of(category: Category) -> Self {
        match category {
            Category::InvalidInput => Self::InvalidRequest,
            Category::PermissionDenied | Category::Conflict => Self::PolicyDenied,
            Category::QuotaExceeded => Self::QuotaExceeded,
            Category::Busy => Self::AuthorityUnavailable,
            Category::TimedOut => Self::OperationTimeout,
            _ => Self::UpstreamOrAuthorityFailure,
        }
    }

    fn status(self) -> StatusCode {
        match self {
            Self::InvalidRequest => StatusCode::BAD_REQUEST,
            Self::PolicyDenied => StatusCode::FORBIDDEN,
            Self::QuotaExceeded => StatusCode::TOO_MANY_REQUESTS,
            Self::AuthorityUnavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::OperationTimeout => StatusCode::GATEWAY_TIMEOUT,
            Self::UpstreamOrAuthorityFailure => StatusCode::BAD_GATEWAY,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request",
            Self::PolicyDenied => "policy_denied",
            Self::QuotaExceeded => "quota_exceeded",
            Self::AuthorityUnavailable => "authority_unavailable",
            Self::OperationTimeout => "operation_timeout",
            Self::UpstreamOrAuthorityFailure => "upstream_or_authority_failure",
        }
    }
}

async fn cleanup<A: Authority>(authority: &A, pending: &Pending) -> Result<()> {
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
    let response = host::with_deadline(
        AUTHORITY_TIMEOUT,
        "gateway cleanup authority",
        authority.request(action),
    )
    .await??;
    if !matches!(response.response.reply, Reply::Reservation(ref reservation)
        if reservation.id == pending.id && reservation.target == pending.target
            && matches!(reservation.state, OperationState::Closed { .. }))
    {
        return Err(Error::internal("gateway cleanup acknowledgement missing"));
    }
    Ok(())
}

pub async fn serve<A: Authority>(
    listeners: Listeners,
    resolver: Resolver,
    authority: Arc<A>,
    stop: CancellationToken,
) -> Result<()> {
    let initial = authority.request(Action::Snapshot).await?;
    let Reply::Snapshot(snapshot) = &initial.response.reply else {
        return Err(Error::internal("gateway snapshot missing"));
    };
    snapshot.policy.validate()?;
    if snapshot.grant.state != State::Active {
        return Err(Error::denied("gateway grant is revoked"));
    }

    let deadline = initial.deadline(snapshot.grant.deadline_millis)?;
    let pending = Arc::new(Mutex::new(Vec::<Pending>::new()));
    let upstreams = Arc::new(Upstreams {
        resolver,
        tls: if snapshot.brokers.is_empty() {
            None
        } else {
            Some(broker::connector()?)
        },
        brokers: snapshot.brokers.clone(),
        proxy: listeners.proxy.clone(),
    });
    let (available, alive) = watch::channel(true);
    let monitor = monitor(
        Arc::clone(&authority),
        snapshot.grant.clone(),
        deadline,
        available,
    );
    let collecting = collect_cleanup(Arc::clone(&authority), Arc::clone(&pending));
    let ending = CancellationToken::new();
    let mut tasks = JoinSet::new();
    tokio::pin!(monitor, collecting);
    let mut result = loop {
        tokio::select! {
            () = stop.cancelled() => break Ok(()),
            result = &mut monitor => break result,
            result = &mut collecting => break result,
            Some(joined) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(error) = joined.map_err(Error::from).and_then(|result| result) {
                    break Err(error);
                }
            }
            accepted = listeners.accept() => {
                let stream = match accepted {
                    Ok(stream) => stream,
                    Err(error) => break Err(error.into()),
                };
                // Reaping happens before admission even if accept and completion
                // became ready together. Pending cleanup also retains capacity.
                if let Err(error) = reap(&mut tasks) {
                    break Err(error);
                }

                if tasks.len() >= MAX_CONNECTIONS || !lock(&pending).is_empty() {
                    continue;
                }

                tasks.spawn(connection(
                    stream,
                    Arc::clone(&upstreams),
                    Arc::clone(&authority),
                    alive.clone(),
                    ending.clone(),
                    Arc::clone(&pending),
                ));
            }
        }
    };
    ending.cancel();
    drop(listeners);
    while let Some(joined) = tasks.join_next().await {
        let finished = joined.map_err(Error::from).and_then(|result| result);
        if finished.is_err() && result.is_ok() {
            result = finished;
        }
    }

    if !lock(&pending).is_empty() {
        return Err(Error::internal(
            "gateway handler cleanup remains unacknowledged",
        ));
    }
    result
}

fn reap(tasks: &mut JoinSet<Result<()>>) -> Result<()> {
    while let Some(joined) = tasks.try_join_next() {
        joined??;
    }
    Ok(())
}

async fn monitor<A: Authority>(
    authority: Arc<A>,
    expected: Grant,
    mut deadline: Instant,
    available: watch::Sender<bool>,
) -> Result<()> {
    let mut delay = POLL_INTERVAL;
    loop {
        tokio::time::sleep(delay).await;
        let renewing = deadline.saturating_duration_since(Instant::now()) < RENEW_MARGIN;
        let action = if renewing {
            Action::Renew {
                request_id: RequestId::new(),
            }
        } else {
            Action::Check
        };
        let limit = if *available.borrow() {
            deadline.min(Instant::now() + AUTHORITY_TIMEOUT)
        } else {
            Instant::now() + AUTHORITY_TIMEOUT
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
        let reachable = update.is_some();
        if let Some(next) = update {
            deadline = next;
            delay = POLL_INTERVAL;
        } else {
            delay = (delay * 2).min(MAX_MONITOR_DELAY);
        }

        available.send_if_modified(|value| {
            let changed = *value != reachable;
            *value = reachable;
            changed
        });
    }
}

// Cleanup remains authorized after revocation or expiry. Poll it independently
// so rejected grant checks cannot strand slots, and slow cleanup cannot delay
// revocation of other active streams. The serving future owns both loops.
async fn collect_cleanup<A: Authority>(
    authority: Arc<A>,
    pending: Arc<Mutex<Vec<Pending>>>,
) -> Result<()> {
    let mut delay = POLL_INTERVAL;
    loop {
        tokio::time::sleep(delay).await;
        let next = lock(&pending).first().cloned();
        let Some(next) = next else {
            delay = POLL_INTERVAL;
            continue;
        };
        if cleanup(authority.as_ref(), &next).await.is_ok() {
            lock(&pending).retain(|entry| entry.id != next.id);
            delay = Duration::ZERO;
        } else {
            delay = (delay.max(POLL_INTERVAL) * 2).min(AUTHORITY_TIMEOUT);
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
    drivers: Mutex<JoinSet<()>>,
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

fn rejection(error: &Error) -> Response<Body> {
    let rejection = Rejection::of(error.category());
    let mut response = response(
        rejection.status(),
        "gateway request denied or upstream outcome uncertain",
    );
    response
        .headers_mut()
        .insert(ERROR_HEADER, HeaderValue::from_static(rejection.as_str()));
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

// Sends a prepared request over `upstream` and returns the response with its
// hop-by-hop fields removed. The connection driver runs in `drivers`.
async fn exchange(
    drivers: &Mutex<JoinSet<()>>,
    upstream: Attachment,
    mut request: Request<Incoming>,
    prepared: request::Prepared,
) -> Result<Response<Incoming>> {
    let (mut sender, connection) = ClientBuilder::new()
        .max_headers(MAX_HEADERS)
        .max_buf_size(MAX_BUFFER_BYTES)
        .handshake(TokioIo::new(upstream))
        .await
        .map_err(|error| Error::internal("upstream HTTP handshake failed").with_source(error))?;
    lock(drivers).spawn(async move {
        let _ = connection.await;
    });
    *request.uri_mut() = prepared.origin;
    *request.headers_mut() = prepared.headers;
    let request = request.map(|incoming| body(incoming, None));
    let mut upstream = sender.send_request(request).await.map_err(|error| {
        let category = Category::retained(&error).unwrap_or(Category::Internal);
        Error::new(category, "upstream request outcome uncertain").with_source(error)
    })?;
    if upstream.status() == StatusCode::SWITCHING_PROTOCOLS {
        return Err(Error::denied("upstream upgrades unsupported"));
    }

    request::strip_hop(upstream.headers_mut())?;
    Ok(upstream)
}

impl<A: Authority> Owner<A> {
    async fn forward(&self, mut request: Request<Incoming>) -> Result<Response<Body>> {
        if !*self.alive.borrow() {
            return Ok(response(
                StatusCode::SERVICE_UNAVAILABLE,
                "gateway authority unavailable",
            ));
        }

        let mut prepared = self.prepare(&request)?;
        let id = RequestId::new();
        let deadline = self.reserve(id, &prepared.target).await?;
        let credential = match &prepared.broker {
            Some(_) => Some(
                host::with_deadline(
                    AUTHORITY_TIMEOUT,
                    "broker credential authority",
                    self.authority.credential(id),
                )
                .await??,
            ),
            None => None,
        };
        let upstream = self.dispatch(id, &prepared, deadline).await?;
        if prepared.tunnel {
            let upgrade = hyper::upgrade::on(&mut request);
            *lock(&self.tunnel) = Some(Tunnel { upgrade, upstream });
            return Ok(response(StatusCode::OK, ""));
        }

        let route = prepared.broker.take();
        let upstream: Attachment = match &route {
            Some(route) => {
                self.broker(route, upstream, &mut prepared.headers, credential)
                    .await?
            }
            None => Box::new(upstream),
        };
        let mut upstream = exchange(&self.drivers, upstream, request, prepared).await?;
        if let Some(route) = &route {
            let headers: HeaderMap = broker::response_headers(upstream.headers(), route);
            *upstream.headers_mut() = headers;
        }
        Ok(upstream.map(|incoming| body(incoming, Some(Arc::clone(&self.complete)))))
    }

    fn prepare(&self, request: &Request<Incoming>) -> Result<request::Prepared> {
        if request.uri().scheme().is_none() && request.method() != hyper::Method::CONNECT {
            return request::prepare_broker(
                request.method(),
                request.uri(),
                request.headers(),
                &self.upstreams.brokers,
                &self.upstreams.proxy,
            );
        }
        request::prepare(request.method(), request.uri(), request.headers())
    }

    // Admits the operation and bounds the connection by its deadline. The
    // operation is recorded first, so a lost reply is still cleaned up.
    async fn reserve(&self, id: RequestId, target: &Target) -> Result<Instant> {
        *lock(&self.operation) = Some(Pending {
            id,
            target: target.clone(),
            complete: false,
        });
        let action = Action::Reserve {
            id,
            target: target.clone(),
        };
        let accepted = match self.authority.request(action).await {
            Ok(accepted) => accepted,
            Err(error) => {
                // A definite rejection admitted nothing that needs cleanup.
                if matches!(
                    error.category(),
                    Category::PermissionDenied
                        | Category::Conflict
                        | Category::QuotaExceeded
                        | Category::InvalidInput
                        | Category::NotFound
                ) {
                    *lock(&self.operation) = None;
                }
                return Err(error);
            }
        };
        let Reply::Reservation(reservation) = &accepted.response.reply else {
            return Err(Error::internal("gateway admission response missing"));
        };
        if reservation.id != id
            || &reservation.target != target
            || reservation.state != OperationState::Admitted
        {
            return Err(Error::denied("gateway operation cannot be replayed"));
        }

        let deadline = accepted.deadline(reservation.deadline_millis)?;
        self.bound.send_replace(Some(Bound {
            deadline,
            idle: Duration::from_secs(u64::from(reservation.idle_seconds)),
        }));
        Ok(deadline)
    }

    // Connects to the destination, then records the dispatch and meters the
    // connection against the operation's byte allowance.
    async fn dispatch(
        &self,
        id: RequestId,
        prepared: &request::Prepared,
        deadline: Instant,
    ) -> Result<Metered<TcpStream, A>> {
        let resolved = self
            .upstreams
            .resolver
            .resolve(&prepared.destination)
            .await?;
        let socket = resolved.connect().await?;
        let dispatched = self.authority.request(Action::Dispatch { id }).await?;
        let Reply::Reservation(reservation) = &dispatched.response.reply else {
            return Err(Error::internal("gateway dispatch response missing"));
        };
        if reservation.id != id || reservation.target != prepared.target {
            return Err(Error::denied("gateway dispatch binding mismatch"));
        }

        Metered::create(
            socket,
            Arc::clone(&self.authority),
            reservation,
            deadline.min(dispatched.deadline(reservation.deadline_millis)?),
            self.activity.clone(),
        )
    }

    async fn broker(
        &self,
        route: &BrokerRoute,
        upstream: Metered<TcpStream, A>,
        headers: &mut HeaderMap,
        credential: Option<Value>,
    ) -> Result<Attachment> {
        let connector = self
            .upstreams
            .tls
            .as_ref()
            .ok_or_else(|| Error::internal("broker TLS unavailable"))?;
        let socket = broker::connect(connector, route, upstream).await?;
        let credential =
            credential.ok_or_else(|| Error::internal("broker credential unavailable"))?;
        broker::inject(headers, route, credential)?;
        Ok(Box::new(socket))
    }
}

async fn guard(
    mut bound: watch::Receiver<Option<Bound>>,
    mut activity: watch::Receiver<Instant>,
    mut alive: watch::Receiver<bool>,
) {
    let initial = Instant::now() + FIRST_REQUEST_TIMEOUT;
    loop {
        let accepted = *bound.borrow();
        if accepted.is_some() && !*alive.borrow() {
            return;
        }

        let deadline = accepted.map_or(initial, |bound| {
            bound.deadline.min(*activity.borrow() + bound.idle)
        });
        tokio::select! {
            () = tokio::time::sleep_until(deadline) => return,
            result = bound.changed() => if result.is_err() { return; },
            result = activity.changed() => if result.is_err() { return; },
            result = alive.changed() => if result.is_err() { return; },
        }
    }
}

fn server() -> ServerBuilder {
    let mut builder = ServerBuilder::new();
    builder
        .keep_alive(false)
        .max_headers(MAX_HEADERS)
        .max_buf_size(MAX_BUFFER_BYTES)
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT);
    builder
}

async fn connection<A: Authority, S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    stream: S,
    upstreams: Arc<Upstreams>,
    authority: Arc<A>,
    alive: watch::Receiver<bool>,
    stop: CancellationToken,
    pending: Arc<Mutex<Vec<Pending>>>,
) -> Result<()> {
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
        server()
            .serve_connection(
                TokioIo::new(Observed {
                    inner: stream,
                    activity,
                }),
                service,
            )
            .with_upgrades()
            .await
            .map_err(|error| Error::internal("guest HTTP connection ended").with_source(error))?;
        let tunnel = lock(&owner.tunnel).take();
        if let Some(tunnel) = tunnel {
            let upgraded = tunnel.upgrade.await.map_err(|error| {
                Error::internal("guest CONNECT upgrade failed").with_source(error)
            })?;
            relay(TokioIo::new(upgraded), tunnel.upstream).await?;
            owner.complete.store(true, Ordering::Release);
        }
        Ok::<_, Error>(())
    };
    tokio::select! {
        _ = serving => {},
        () = guard(bound_rx, activity_rx, alive) => {},
        () = stop.cancelled() => {},
    }

    let mut drivers = mem::take(&mut *lock(&owner.drivers));
    drivers.abort_all();
    while drivers.join_next().await.is_some() {}
    drop(lock(&owner.tunnel).take());
    let operation = lock(&owner.operation).take();
    if let Some(mut operation) = operation {
        operation.complete = owner.complete.load(Ordering::Acquire);
        if cleanup(owner.authority.as_ref(), &operation).await.is_err() {
            lock(&pending).push(operation);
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
    // Once one direction ends, the other has a bounded time to drain.
    tokio::select! {
        result = &mut outbound => {
            result?;
            host::with_deadline(TUNNEL_DRAIN, "tunnel drain", &mut inbound).await?
        }
        result = &mut inbound => {
            result?;
            host::with_deadline(TUNNEL_DRAIN, "tunnel drain", &mut outbound).await?
        }
    }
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

#[cfg(test)]
mod tests;
