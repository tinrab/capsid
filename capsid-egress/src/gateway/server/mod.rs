mod public;
mod via;

use std::{
    collections::BTreeMap,
    convert::Infallible,
    io, mem,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use capsid_client::Attachment;
use capsid_core::{
    Category, Failure, find, named_enum,
    retry::Backoff,
    sync::lock,
    units::{KIB, bytes_usize},
};
use capsid_host::{
    net::{
        self, Acceptor, Activity, ErrorLog, Tracked,
        body::{Body, full},
    },
    secret::Value,
};
use capsid_model::{InstanceId, RequestId};
use futures_util::stream;
use http_body_util::{BodyExt, StreamBody};
use hyper::{
    Method, Request, Response, StatusCode, Uri,
    body::{Body as _, Incoming},
    client::conn::http1::Builder as ClientBuilder,
    header::{self, HeaderMap, HeaderValue},
    server::conn::http1::Builder as ServerBuilder,
    service::service_fn,
    upgrade::{self, OnUpgrade},
};
use hyper_util::rt::{TokioIo, TokioTimer};
pub use public::serve_public;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream},
    sync::watch,
    task::{JoinError, JoinSet},
    time::{self, Instant},
};
use tokio_util::sync::CancellationToken;

use crate::{
    access::{BrokerRoute, Destination, Via},
    error::{Error, Result},
    gateway::{
        AUTHORITY_TIMEOUT, Authority, Metered, broker,
        request::{self, Handling, MAX_HEADERS, Prepared},
    },
    grants::{Action, Grant, OperationState, Outcome, Reply, State, Target},
    resolver::Resolver,
};

const MAX_CONNECTIONS: usize = 64;

const MAX_BUFFER_BYTES: usize = bytes_usize(32 * KIB);

const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);

const FIRST_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

const POLL_INTERVAL: Duration = Duration::from_millis(250);

const MAX_MONITOR_DELAY: Duration = Duration::from_secs(30);

const RENEW_MARGIN: Duration = Duration::from_secs(1);

const TUNNEL_DRAIN_GRACE: Duration = Duration::from_secs(1);

const ERROR_HEADER: &str = "x-capsid-egress-error";

struct Upstreams {
    resolver: Resolver,

    brokers: BTreeMap<String, BrokerRoute>,

    tls: Option<tokio_rustls::TlsConnector>,

    proxy: String,

    via: Option<Via>,

    instance: InstanceId,
}

pub struct Listener {
    pub tcp: TcpListener,

    pub proxy: String,
}

impl net::Accept for Listener {
    type Stream = TcpStream;

    async fn accept(&mut self) -> io::Result<TcpStream> {
        Ok(self.tcp.accept().await?.0)
    }
}

#[derive(Clone)]
struct Pending {
    id: RequestId,

    target: Target,

    complete: bool,
}

named_enum! {
    // What the guest sees when the gateway refuses or loses a request.
    #[derive(Clone, Copy, Serialize, Deserialize)]
    enum Rejection {
        InvalidRequest = "invalid_request",
        PolicyDenied = "policy_denied",
        QuotaExceeded = "quota_exceeded",
        AuthorityUnavailable = "authority_unavailable",
        OperationTimeout = "operation_timeout",
        ProxyRefused = "proxy_refused",
        UpstreamOrAuthorityFailure = "upstream_or_authority_failure",
    }
}

impl Rejection {
    fn of(category: Category) -> Self {
        match category {
            Category::InvalidInput => Self::InvalidRequest,
            // A revoked or expired grant is a conflict to the authority.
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
            Self::ProxyRefused | Self::UpstreamOrAuthorityFailure => StatusCode::BAD_GATEWAY,
        }
    }

    fn response(self) -> Response<Body> {
        let mut response = response(
            self.status(),
            "gateway request denied or upstream outcome uncertain",
        );
        response
            .headers_mut()
            .insert(ERROR_HEADER, HeaderValue::from_static(self.as_str()));
        response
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
    let response = capsid_host::with_deadline(
        AUTHORITY_TIMEOUT,
        "gateway cleanup authority",
        authority.request(action),
    )
    .await??;
    if !matches!(response.response.reply, Reply::Reservation(ref reservation)
        if reservation.id == pending.id && reservation.target == pending.target
            && matches!(reservation.state, OperationState::Closed { .. }))
    {
        return Err(Error::unexpected_reply("the egress authority"));
    }
    Ok(())
}

pub async fn serve<A: Authority>(
    listener: Listener,
    resolver: Resolver,
    authority: Arc<A>,
    stop: CancellationToken,
) -> Result<()> {
    let initial = authority.request(Action::Snapshot).await?;
    let Reply::Snapshot(snapshot) = &initial.response.reply else {
        return Err(Error::unexpected_reply("the egress authority"));
    };
    snapshot.policy.validate()?;
    if snapshot.grant.state != State::Active {
        return Err(Error::denied("gateway grant is revoked"));
    }

    let deadline = initial.deadline(snapshot.grant.expires_at)?;
    let via = snapshot.policy.via.clone();
    let upstreams = Upstreams {
        resolver,
        tls: if snapshot.brokers.is_empty() && !via.as_ref().is_some_and(|via| via.tls) {
            None
        } else {
            Some(broker::connector()?)
        },
        brokers: snapshot.brokers.clone(),
        proxy: listener.proxy.clone(),
        via,
        instance: snapshot.grant.scope.instance,
    };
    let mut acceptor = Acceptor::new(listener, "egress gateway");
    let (available, alive) = watch::channel(true);
    let mut connections = Connections::new(upstreams, Arc::clone(&authority), alive);
    let monitor = monitor(
        Arc::clone(&authority),
        snapshot.grant.clone(),
        deadline,
        available,
    );
    let collecting = collect_cleanup(Arc::clone(&authority), Arc::clone(&connections.pending));
    tokio::pin!(monitor, collecting);
    let result = loop {
        tokio::select! {
            () = stop.cancelled() => break Ok(()),
            result = &mut monitor => break result,
            result = &mut collecting => break result,
            Some(joined) = connections.tasks.join_next(), if !connections.tasks.is_empty() => {
                if let Err(error) = report_connection(joined, &connections.errors) {
                    break Err(error);
                }
            }
            stream = acceptor.next() => {
                if let Err(error) = connections.admit(stream) {
                    break Err(error);
                }
            }
        }
    };
    drop(acceptor);
    connections.finish(result).await
}

// The guest connections a gateway serves, and the cleanup they leave for the
// authority to acknowledge.
struct Connections<A> {
    upstreams: Arc<Upstreams>,

    authority: Arc<A>,

    alive: watch::Receiver<bool>,

    ending: CancellationToken,

    pending: Arc<Mutex<Vec<Pending>>>,

    errors: ErrorLog,

    tasks: JoinSet<Result<()>>,
}

impl<A: Authority> Connections<A> {
    fn new(upstreams: Upstreams, authority: Arc<A>, alive: watch::Receiver<bool>) -> Self {
        Self {
            upstreams: Arc::new(upstreams),
            authority,
            alive,
            ending: CancellationToken::new(),
            pending: Arc::default(),
            errors: ErrorLog::new("egress connection failed"),
            tasks: JoinSet::new(),
        }
    }

    // Serves an accepted connection, or closes it when the gateway is full or
    // still owes the authority cleanup, which also retains capacity.
    fn admit(&mut self, stream: TcpStream) -> Result<()> {
        // Reaping comes before admission even if accept and completion became
        // ready together.
        reap(&mut self.tasks, &self.errors)?;
        if self.tasks.len() >= MAX_CONNECTIONS || !lock(&self.pending).is_empty() {
            return Ok(());
        }

        self.tasks.spawn(connection(
            stream,
            Arc::clone(&self.upstreams),
            Arc::clone(&self.authority),
            self.alive.clone(),
            self.ending.clone(),
            Arc::clone(&self.pending),
        ));
        Ok(())
    }

    // Ends every connection and waits for them; the first failure wins, and a
    // gateway that ends with cleanup unacknowledged fails.
    async fn finish(mut self, mut result: Result<()>) -> Result<()> {
        self.ending.cancel();
        while let Some(joined) = self.tasks.join_next().await {
            let ended = report_connection(joined, &self.errors);
            if ended.is_err() && result.is_ok() {
                result = ended;
            }
        }

        if !lock(&self.pending).is_empty() {
            return Err(Error::internal(
                "gateway handler cleanup remains unacknowledged",
            ));
        }
        result
    }
}

fn reap(tasks: &mut JoinSet<Result<()>>, errors: &ErrorLog) -> Result<()> {
    while let Some(joined) = tasks.try_join_next() {
        report_connection(joined, errors)?;
    }
    Ok(())
}

// A failed connection is the guest's or the upstream's problem and ends only that
// connection; a panicked handler is a gateway bug and ends the gateway.
fn report_connection(joined: Result<Result<()>, JoinError>, errors: &ErrorLog) -> Result<()> {
    if let Err(error) = joined? {
        errors.report(&error);
    }
    Ok(())
}

// Aborts the upstream connection drivers that still run and returns the first
// error among those that had already finished.
async fn finish_drivers(drivers: &Mutex<JoinSet<Result<()>>>) -> Result<()> {
    let mut drivers = mem::take(&mut *lock(drivers));
    drivers.abort_all();
    let mut result = Ok(());
    while let Some(joined) = drivers.join_next().await {
        if let Ok(Err(error)) = joined
            && result.is_ok()
        {
            result = Err(error);
        }
    }
    result
}

async fn monitor<A: Authority>(
    authority: Arc<A>,
    expected: Grant,
    mut deadline: Instant,
    available: watch::Sender<bool>,
) -> Result<()> {
    let mut delays = Backoff::new(POLL_INTERVAL, MAX_MONITOR_DELAY);
    loop {
        time::sleep(delays.next()).await;
        let renewing = deadline.saturating_duration_since(Instant::now()) < RENEW_MARGIN;
        let action = if renewing {
            Action::Renew {
                id: RequestId::new(),
            }
        } else {
            Action::Check
        };
        let limit = if *available.borrow() {
            deadline.min(Instant::now() + AUTHORITY_TIMEOUT)
        } else {
            Instant::now() + AUTHORITY_TIMEOUT
        };
        let reply = time::timeout_at(limit, authority.request(action)).await;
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
            reply.deadline(grant.expires_at).ok()
        });
        let reachable = update.is_some();
        if let Some(next) = update {
            deadline = next;
            delays.reset();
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
    let mut delays = Backoff::new(POLL_INTERVAL, AUTHORITY_TIMEOUT);
    loop {
        time::sleep(delays.next()).await;
        loop {
            let next = lock(&pending).first().cloned();
            let Some(next) = next else {
                delays.reset();
                break;
            };
            if cleanup(authority.as_ref(), &next).await.is_err() {
                break;
            }

            lock(&pending).retain(|entry| entry.id != next.id);
            delays.reset();
        }
    }
}

#[derive(Clone, Copy)]
struct Bound {
    deadline: Instant,

    idle: Duration,
}

struct Tunnel {
    upgrade: OnUpgrade,

    upstream: Attachment,
}

struct Owner<A> {
    authority: Arc<A>,

    upstreams: Arc<Upstreams>,

    alive: watch::Receiver<bool>,

    operation: Mutex<Option<Pending>>,

    drivers: Mutex<JoinSet<Result<()>>>,

    tunnel: Mutex<Option<Tunnel>>,

    bound: watch::Sender<Option<Bound>>,

    activity: Activity,

    complete: Arc<AtomicBool>,
}

fn response(status: StatusCode, message: &'static str) -> Response<Body> {
    let mut response = Response::new(full(message));
    *response.status_mut() = status;
    response
}

fn rejection(error: &Error) -> Response<Body> {
    Rejection::of(error.category()).response()
}

// Passes a body on, and notes in `complete` when it has ended.
fn without_trailers(body: Incoming, complete: Option<Arc<AtomicBool>>) -> Body {
    if body.is_end_stream()
        && let Some(complete) = &complete
    {
        complete.store(true, Ordering::Release);
    }

    let frames = stream::unfold((body, complete), |(mut body, complete)| async move {
        loop {
            match body.frame().await {
                Some(Ok(frame)) if frame.is_trailers() => {}
                Some(frame) => {
                    // Hyper may stop polling once Content-Length is satisfied.
                    // Observing the final frame must not require another poll.
                    if frame.is_ok()
                        && body.is_end_stream()
                        && let Some(complete) = &complete
                    {
                        complete.store(true, Ordering::Release);
                    }
                    return Some((frame.map_err(io::Error::other), (body, complete)));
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
    drivers: &Mutex<JoinSet<Result<()>>>,
    upstream: Attachment,
    mut request: Request<Incoming>,
    origin: Uri,
    headers: HeaderMap,
) -> Result<Response<Incoming>> {
    let (mut sender, connection) = ClientBuilder::new()
        .max_headers(MAX_HEADERS)
        .max_buf_size(MAX_BUFFER_BYTES)
        .handshake(TokioIo::new(upstream))
        .await
        .map_err(|error| Error::internal("upstream HTTP handshake failed").with_source(error))?;
    lock(drivers).spawn(async move {
        connection
            .await
            .map_err(|error| Error::internal("upstream HTTP connection failed").with_source(error))
    });
    *request.uri_mut() = origin;
    *request.headers_mut() = headers;
    let request = request.map(|incoming| without_trailers(incoming, None));
    let mut upstream = sender.send_request(request).await.map_err(|error| {
        // Only a category this side gave; an upstream I/O or TLS error is not
        // the guest's request failing.
        let category = find::<Failure>(&error).map_or(Category::Internal, Failure::category);
        Error::failure(category, "upstream request outcome uncertain").with_source(error)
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

        let Prepared {
            target,
            destination,
            mut headers,
            origin,
            handling,
        } = self.prepare(&request)?;
        let id = RequestId::new();
        let deadline = self.reserve(id, &target).await?;
        match handling {
            Handling::Tunnel => {
                let upstream = if let Some(via) = &self.upstreams.via {
                    let (proxy, login) = self.dial(id, &target, via, deadline).await?;
                    match via::tunnel(&self.drivers, proxy, &destination, login).await? {
                        Some(tunnel) => tunnel,
                        None => return Ok(self.refused()),
                    }
                } else {
                    Box::new(self.dispatch(id, &target, &destination, deadline).await?)
                };
                let upgrade = upgrade::on(&mut request);
                *lock(&self.tunnel) = Some(Tunnel { upgrade, upstream });
                Ok(response(StatusCode::OK, ""))
            }
            Handling::Forward => {
                let Some(via) = &self.upstreams.via else {
                    let upstream = self.dispatch(id, &target, &destination, deadline).await?;
                    let reply =
                        exchange(&self.drivers, Box::new(upstream), request, origin, headers)
                            .await?;
                    return Ok(self.passed(reply));
                };
                let (proxy, login) = self.dial(id, &target, via, deadline).await?;
                if let Some(login) = login {
                    headers.insert(header::PROXY_AUTHORIZATION, login);
                }

                let absolute = request.uri().clone();
                let reply = exchange(&self.drivers, proxy, request, absolute, headers).await?;
                if reply.status() == StatusCode::PROXY_AUTHENTICATION_REQUIRED {
                    return Ok(self.refused());
                }
                Ok(self.passed(reply))
            }
            Handling::Broker(route) => {
                let credential = self.credential(id).await?;
                let upstream = self.dispatch(id, &target, &destination, deadline).await?;
                let upstream = self.secure(&destination, upstream).await?;
                broker::inject(&mut headers, &route, credential)?;
                let mut reply = exchange(&self.drivers, upstream, request, origin, headers).await?;
                *reply.headers_mut() = broker::response_headers(reply.headers(), &route);
                Ok(self.passed(reply))
            }
        }
    }

    // The authority releases it only until the dispatch.
    async fn credential(&self, id: RequestId) -> Result<Value> {
        capsid_host::with_deadline(
            AUTHORITY_TIMEOUT,
            "upstream credential authority",
            self.authority.credential(id),
        )
        .await?
    }

    async fn secure(
        &self,
        destination: &Destination,
        upstream: Metered<TcpStream, A>,
    ) -> Result<Attachment> {
        let connector = self
            .upstreams
            .tls
            .as_ref()
            .ok_or_else(|| Error::internal("upstream TLS unavailable"))?;
        let stream = broker::connect(connector, &destination.host, upstream).await?;
        Ok(Box::new(stream))
    }

    // Connects to the policy's proxy, and returns what to log in there with.
    async fn dial(
        &self,
        id: RequestId,
        target: &Target,
        via: &Via,
        deadline: Instant,
    ) -> Result<(Attachment, Option<HeaderValue>)> {
        let login = match &via.login {
            Some(login) => Some(via::authorization(
                login,
                self.upstreams.instance,
                &self.credential(id).await?,
            )?),
            None => None,
        };
        let proxy = self.dispatch(id, target, &via.proxy, deadline).await?;
        let proxy = if via.tls {
            self.secure(&via.proxy, proxy).await?
        } else {
            Box::new(proxy)
        };
        Ok((proxy, login))
    }

    // The policy's proxy answered, and not with what the guest asked for.
    fn refused(&self) -> Response<Body> {
        self.complete.store(true, Ordering::Release);
        Rejection::ProxyRefused.response()
    }

    // A reply whose body, once the guest has all of it, completes the
    // operation.
    fn passed(&self, reply: Response<Incoming>) -> Response<Body> {
        reply.map(|incoming| without_trailers(incoming, Some(Arc::clone(&self.complete))))
    }

    fn prepare(&self, request: &Request<Incoming>) -> Result<Prepared> {
        if request.uri().scheme().is_none() && request.method() != Method::CONNECT {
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
            return Err(Error::unexpected_reply("the egress authority"));
        };
        if reservation.id != id
            || &reservation.target != target
            || reservation.state != OperationState::Admitted
        {
            return Err(Error::denied("gateway operation cannot be replayed"));
        }

        let deadline = accepted.deadline(reservation.expires_at)?;
        self.bound.send_replace(Some(Bound {
            deadline,
            idle: Duration::from_millis(reservation.idle_ms),
        }));
        Ok(deadline)
    }

    // Connects to the destination, then records the dispatch and meters the
    // connection against the operation's byte allowance.
    async fn dispatch(
        &self,
        id: RequestId,
        target: &Target,
        destination: &Destination,
        deadline: Instant,
    ) -> Result<Metered<TcpStream, A>> {
        let resolved = self.upstreams.resolver.resolve(destination).await?;
        let socket = resolved.connect().await?;
        let dispatched = self.authority.request(Action::Dispatch { id }).await?;
        let Reply::Reservation(reservation) = &dispatched.response.reply else {
            return Err(Error::unexpected_reply("the egress authority"));
        };
        if reservation.id != id || reservation.target != *target {
            return Err(Error::denied("gateway dispatch binding mismatch"));
        }

        Metered::create(
            socket,
            Arc::clone(&self.authority),
            reservation,
            deadline.min(dispatched.deadline(reservation.expires_at)?),
            self.activity.clone(),
        )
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
            () = time::sleep_until(deadline) => return,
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
    let activity = Activity::new();
    let activity_rx = activity.subscribe();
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
            .serve_connection(TokioIo::new(Tracked::new(stream, activity)), service)
            .with_upgrades()
            .await
            .map_err(|error| Error::internal("guest HTTP connection ended").with_source(error))?;
        let tunnel = lock(&owner.tunnel).take();
        if let Some(tunnel) = tunnel {
            let upgraded = tunnel.upgrade.await.map_err(|error| {
                Error::internal("guest CONNECT upgrade failed").with_source(error)
            })?;
            net::relay_with_drain(TokioIo::new(upgraded), tunnel.upstream, TUNNEL_DRAIN_GRACE)
                .await?;
            owner.complete.store(true, Ordering::Release);
        }
        Ok::<_, Error>(())
    };
    let served = tokio::select! {
        result = serving => result,
        () = guard(bound_rx, activity_rx, alive) => Ok(()),
        () = stop.cancelled() => Ok(()),
    };

    let drained = finish_drivers(&owner.drivers).await;
    drop(lock(&owner.tunnel).take());
    let operation = lock(&owner.operation).take();
    if let Some(mut operation) = operation {
        operation.complete = owner.complete.load(Ordering::Acquire);
        if cleanup(owner.authority.as_ref(), &operation).await.is_err() {
            lock(&pending).push(operation);
        }
    }
    served.and(drained)
}

#[cfg(test)]
mod tests;
