//! Standalone listeners, route/session ownership, and streaming HTTP proxying.

use super::{
    CONTROL_LIMIT, PROTOCOL, Register, Status, denied, invalid, loopback,
    registry::Registry,
    traffic::{Counters, Traffic},
    transport::{self, Jobs},
    visitor,
};
use crate::cluster::outbound::multiplex;
use axum::{
    body::Body,
    http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, header},
};
use hyper::{body::Incoming, client::conn::http1};
use hyper_util::rt::TokioIo;
use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
    sync::{Mutex, Semaphore, mpsc},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Operator-supplied certificate chain and private key for both relay listeners.
pub struct Tls {
    /// PEM certificate chain covering the connector and application hostnames.
    pub certificate: PathBuf,
    /// PEM private key.
    pub key: PathBuf,
}

/// Independent HTTP relay. No worker enrollment, daemon, or VM is required.
pub struct Relay {
    /// Private durable ownership registry directory.
    pub state_dir: PathBuf,
    /// Visitor HTTP(S) listener.
    pub applications: SocketAddr,
    /// Separate authenticated connector/control HTTP(S) listener.
    pub connectors: SocketAddr,
    /// Required for non-loopback listeners.
    pub tls: Option<Tls>,
    /// Explicitly allow plaintext on literal loopback listeners only.
    pub insecure_loopback: bool,
    /// Maximum inactivity on each application stream.
    pub idle_timeout: Duration,
    /// Per-stream bytes per second in each direction; zero disables pacing.
    pub bytes_per_second: u64,
}

#[derive(Clone)]
struct Session {
    generation: Uuid,
    incarnation: Uuid,
    handle: multiplex::Handle,
    stop: CancellationToken,
    counters: Arc<Counters>,
    error: Arc<Mutex<Option<String>>>,
}

struct State {
    root: PathBuf,
    sessions: Mutex<BTreeMap<Uuid, Session>>,
    operations: Arc<Semaphore>,
    application_operations: Arc<Semaphore>,
    connector_capacity: Arc<Semaphore>,
    jobs: Jobs,
    stop: CancellationToken,
    secure: bool,
    port: u16,
    idle_timeout: Duration,
    bytes_per_second: u64,
}

impl State {
    async fn database<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Registry) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        self.database_using(Arc::clone(&self.operations), operation)
            .await
    }
    async fn database_using<T: Send + 'static>(
        &self,
        capacity: Arc<Semaphore>,
        operation: impl FnOnce(&mut Registry) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let permit = capacity.try_acquire_owned().map_err(|_| {
            io::Error::new(io::ErrorKind::WouldBlock, "tunnel registry is at capacity")
        })?;
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            operation(&mut Registry::open(&root)?)
        })
        .await
        .map_err(io::Error::other)?
    }
    fn endpoint(&self, status: &mut Status) {
        let scheme = if self.secure { "https" } else { "http" };
        let suffix = if (self.secure && self.port == 443) || (!self.secure && self.port == 80) {
            String::new()
        } else {
            format!(":{}", self.port)
        };
        status.endpoint = format!("{scheme}://{}{suffix}", status.hostname);
    }
    async fn observe(&self, mut status: Status) -> Status {
        self.endpoint(&mut status);
        if let Some(session) = self.sessions.lock().await.get(&status.id).cloned() {
            status.connected = !session.stop.is_cancelled() && !session.handle.closed();
            status.active_streams = session.counters.active.load(Ordering::Relaxed);
            status.bytes_to_upstream = session.counters.sent.load(Ordering::Relaxed);
            status.bytes_from_upstream = session.counters.received.load(Ordering::Relaxed);
            status.last_error = session.error.lock().await.clone();
        }
        status
    }
    async fn fence(&self, id: Uuid) {
        if let Some(session) = self.sessions.lock().await.get(&id) {
            session.stop.cancel();
        }
    }
}

impl Relay {
    /// Serve until cancellation, then cancel and observe all owned connection tasks.
    pub async fn serve(self, stop: CancellationToken) -> io::Result<()> {
        if self.idle_timeout < Duration::from_secs(1)
            || self.idle_timeout > Duration::from_secs(24 * 3600)
        {
            return Err(invalid("idle timeout must be 1..86400 seconds"));
        }
        let tls = match &self.tls {
            Some(tls) => Some(transport::acceptor(&tls.certificate, &tls.key)?),
            None if self.insecure_loopback => {
                loopback(self.applications)?;
                loopback(self.connectors)?;
                None
            }
            None => {
                return Err(invalid(
                    "relay requires --certificate and --key, or --insecure-loopback",
                ));
            }
        };
        let root = self.state_dir.clone();
        tokio::task::spawn_blocking(move || Registry::open(&root).map(|_| ()))
            .await
            .map_err(io::Error::other)??;
        // A process-held lock avoids two relay incarnations owning the same registry.
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.state_dir.join("tunnels.db"))?;
        rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive)?;
        let application = TcpListener::bind(self.applications).await?;
        let connector = TcpListener::bind(self.connectors).await?;
        let (jobs, mut work) = mpsc::channel(256);
        let state = Arc::new(State {
            root: self.state_dir,
            sessions: Mutex::new(BTreeMap::new()),
            operations: Arc::new(Semaphore::new(4)),
            application_operations: Arc::new(Semaphore::new(16)),
            connector_capacity: Arc::new(Semaphore::new(64)),
            jobs,
            stop: stop.clone(),
            secure: tls.is_some(),
            port: application.local_addr()?.port(),
            idle_timeout: self.idle_timeout,
            bytes_per_second: self.bytes_per_second,
        });
        let application_capacity = Arc::new(Semaphore::new(128));
        let control_capacity = Arc::new(Semaphore::new(32));
        let mut tasks = JoinSet::new();
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        eprintln!(
            "Tunnel relay applications={} connectors={}",
            application.local_addr()?,
            connector.local_addr()?
        );
        let result = loop {
            tokio::select! {
                _ = stop.cancelled() => break Ok(()),
                Some(result) = tasks.join_next(), if !tasks.is_empty() => report(result),
                Some(job) = work.recv() => { tasks.spawn(job); },
                _ = tick.tick() => {
                    let sessions: Vec<_> = state.sessions.lock().await.iter().filter(|(_, session)| !session.stop.is_cancelled()).map(|(id, session)| (*id, session.incarnation)).collect();
                    for (id, incarnation) in sessions {
                        let valid = state.database(move |registry| registry.accepts_incarnation(id, incarnation)).await;
                        match valid {
                            Ok(()) => {},
                            // Fail closed if authorization cannot be revalidated.
                            Err(_) => state.fence(id).await,
                        }
                    }
                }
                accepted = application.accept() => {
                    let (socket, peer) = match accepted { Ok(connection) => connection, Err(error) => break Err(error) };
                    let Ok(permit) = Arc::clone(&application_capacity).try_acquire_owned() else { continue; };
                    let state = Arc::clone(&state);
                    let tls = tls.clone();
                    tasks.spawn(async move {
                        let _permit = permit;
                        transport::configure(&socket)?;
                        let socket: transport::Socket = if let Some(tls) = tls { Box::new(transport::deadline(async { tls.accept(socket).await.map_err(io::Error::other) }).await?) } else { Box::new(socket) };
                        let stop = state.stop.clone();
                        transport::serve(socket, stop, move |request| application_request(Arc::clone(&state), request, peer)).await
                    });
                }
                accepted = connector.accept() => {
                    let (socket, _) = match accepted { Ok(connection) => connection, Err(error) => break Err(error) };
                    let Ok(permit) = Arc::clone(&control_capacity).try_acquire_owned() else { continue; };
                    let state = Arc::clone(&state);
                    let tls = tls.clone();
                    tasks.spawn(async move {
                        let _permit = permit;
                        transport::configure(&socket)?;
                        let socket: transport::Socket = if let Some(tls) = tls { Box::new(transport::deadline(async { tls.accept(socket).await.map_err(io::Error::other) }).await?) } else { Box::new(socket) };
                        let stop = state.stop.clone();
                        transport::serve(socket, stop, move |request| control_request(Arc::clone(&state), request)).await
                    });
                }
            }
        };
        state.stop.cancel();
        for session in state.sessions.lock().await.values() {
            session.stop.cancel();
        }
        tasks.shutdown().await;
        // Aborting an async caller does not terminate an already-running SQLite
        // operation. Observe those bounded owners before releasing the relay lock.
        let _control = Arc::clone(&state.operations).acquire_many_owned(4).await;
        let _applications = Arc::clone(&state.application_operations)
            .acquire_many_owned(16)
            .await;
        result
    }
}

fn report(result: Result<io::Result<()>, tokio::task::JoinError>) {
    match result {
        Ok(Ok(())) => {}
        // Never print HTTP parse errors: some contain visitor input.
        Ok(Err(error)) => eprintln!("tunnel connection ended: {:?}", error.kind()),
        Err(error) if error.is_cancelled() => {}
        Err(_) => eprintln!("tunnel connection task failed"),
    }
}

async fn control_request(state: Arc<State>, mut request: Request<Incoming>) -> Response<Body> {
    match control(&state, &mut request).await {
        Ok(response) => response,
        Err(error) => failure(&error),
    }
}
async fn control(
    state: &Arc<State>,
    request: &mut Request<Incoming>,
) -> io::Result<Response<Body>> {
    let secret = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or_else(denied)?
        .to_owned();
    let authenticate = secret.clone();
    let record = state
        .database(move |registry| registry.authenticate(&authenticate))
        .await?;
    match (request.method(), request.uri().path()) {
        (&Method::GET, "/v1/tunnels") | (&Method::GET, "/v1/tunnel") => {
            let status = state.observe(record.status).await;
            json(if request.uri().path() == "/v1/tunnels" {
                serde_json::json!([status])
            } else {
                serde_json::json!(status)
            })
        }
        (&Method::DELETE, "/v1/tunnel") => {
            let status = state
                .database(move |registry| registry.stop(&secret))
                .await?;
            state.fence(status.id).await;
            json(serde_json::json!(state.observe(status).await))
        }
        (&Method::POST, "/v1/connect") => {
            if !request
                .headers()
                .get(header::UPGRADE)
                .is_some_and(|value| value == PROTOCOL)
                || !has_connection_upgrade(request.headers())
            {
                return Err(invalid("connector requires the versioned HTTP upgrade"));
            }
            // Registration is carried in a bounded header so the upgrade has no
            // ambiguous request-body framing.
            if request
                .headers()
                .get(header::CONTENT_LENGTH)
                .is_some_and(|value| value != "0")
                || request.headers().contains_key(header::TRANSFER_ENCODING)
            {
                return Err(invalid("connector upgrade must not carry a body"));
            }
            let registration = request
                .headers()
                .get("x-cell-tunnel-registration")
                .ok_or_else(|| invalid("missing tunnel registration"))?;
            if registration.as_bytes().len() > CONTROL_LIMIT {
                return Err(invalid("oversized tunnel registration"));
            }
            let registration: Register = serde_json::from_slice(registration.as_bytes())
                .map_err(|_| invalid("invalid tunnel registration"))?;
            let incarnation = registration.incarnation;
            let permit = Arc::clone(&state.connector_capacity)
                .try_acquire_owned()
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "connector session capacity reached",
                    )
                })?;
            let status = state
                .database(move |registry| registry.register(&secret, &registration))
                .await?;
            let upgrade = hyper::upgrade::on(request);
            let state = Arc::clone(state);
            let jobs = state.jobs.clone();
            transport::submit(&jobs, async move {
                let _permit = permit;
                let upgraded =
                    transport::deadline(async { upgrade.await.map_err(io::Error::other) }).await?;
                let mut socket = TokioIo::new(upgraded);
                let (handle, _incoming, driver) = multiplex::channel();
                let generation = Uuid::new_v4();
                let stop = state.stop.child_token();
                let mut sessions = state.sessions.lock().await;
                let id = status.id;
                state
                    .database(move |registry| registry.accepts_incarnation(id, incarnation))
                    .await?;
                let previous = sessions.get(&status.id).cloned();
                let counters = previous.as_ref().map_or_else(
                    || Arc::new(Counters::default()),
                    |session| Arc::clone(&session.counters),
                );
                let session = Session {
                    generation,
                    incarnation,
                    handle,
                    stop: stop.clone(),
                    counters,
                    error: Arc::new(Mutex::new(None)),
                };
                if let Some(old) = sessions.insert(status.id, session) {
                    old.stop.cancel();
                }
                drop(sessions);
                let acknowledged = state.observe(status.clone()).await;
                if let Err(error) = transport::write_control(&mut socket, &acknowledged).await {
                    stop.cancel();
                    return Err(error);
                }
                let result = tokio::select! { _ = stop.cancelled() => Ok(()), result = driver.run(socket, yamux::Mode::Server) => result };
                stop.cancel();
                if let Some(current) = state
                    .sessions
                    .lock()
                    .await
                    .get(&status.id)
                    .filter(|session| session.generation == generation)
                {
                    *current.error.lock().await = Some(
                        if result.is_err() {
                            "connector disconnected"
                        } else {
                            "connector session closed"
                        }
                        .into(),
                    );
                }
                result
            })?;
            let mut response = visitor::response(StatusCode::SWITCHING_PROTOCOLS, Body::empty());
            response
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
            response
                .headers_mut()
                .insert(header::UPGRADE, HeaderValue::from_static(PROTOCOL));
            Ok(response)
        }
        _ => Ok(visitor::response(
            StatusCode::NOT_FOUND,
            "unknown tunnel control operation",
        )),
    }
}

async fn application_request(
    state: Arc<State>,
    mut request: Request<Incoming>,
    peer: SocketAddr,
) -> Response<Body> {
    let mut error_session: Option<Session> = None;
    let result = async {
        if request.uri().scheme().is_some() || request.uri().authority().is_some() || request.method() == Method::CONNECT { return Err(invalid("tunnel requires an origin-form HTTP request")); }
        let host = request.headers().get(header::HOST).and_then(|host| host.to_str().ok()).ok_or_else(|| invalid("application hostname missing"))?;
        let authority = host.parse::<axum::http::uri::Authority>().map_err(|_| invalid("invalid application hostname"))?;
        let host = authority.host().to_ascii_lowercase();
        let record = state.database_using(Arc::clone(&state.application_operations), move |registry| registry.hostname(&host)).await?.ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "tunnel hostname is not registered"))?;
        if !record.status.enabled || record.status.revoked { return Ok(visitor::response(StatusCode::GONE, "tunnel is stopped")); }
        let status = state.observe(record.status).await;
        if request.uri().path() == visitor::LOGIN { return Ok(visitor::login(request, &status, &record.visitor_hash, state.secure).await); }
        if !status.public && !visitor::authorized(request.headers(), &record.visitor_hash, state.secure) { return Ok(visitor::challenge()); }
        let session = state.sessions.lock().await.get(&status.id).cloned().filter(|session| !session.stop.is_cancelled() && !session.handle.closed()).ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "tunnel connector is offline"))?;
        error_session = Some(session.clone());
        let websocket = request.headers().get(header::UPGRADE).is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"websocket")) && has_connection_upgrade(request.headers());
        if request.headers().contains_key(header::UPGRADE) && !websocket { return Err(invalid("only WebSocket upgrades are supported")); }
        let visitor_upgrade = websocket.then(|| hyper::upgrade::on(&mut request));
        visitor::strip_request(request.headers_mut());
        strip_hop_headers(request.headers_mut(), websocket);
        request.headers_mut().insert("x-forwarded-for", HeaderValue::from_str(&peer.ip().to_string()).map_err(io::Error::other)?);
        request.headers_mut().insert("x-forwarded-proto", HeaderValue::from_static(if state.secure { "https" } else { "http" }));
        request.headers_mut().insert("x-forwarded-host", HeaderValue::from_str(&status.hostname).map_err(io::Error::other)?);
        request.headers_mut().remove("forwarded");
        let (mut sender, upstream_request, activity) = transport::deadline(async {
            let mut stream = session.handle.try_open().await?;
            // Yamux opens streams lazily on their first outgoing frame.
            stream.write_u8(0).await?;
            stream.flush().await?;
            let accepted = stream.read_u8().await?;
            if accepted != 0 { return Err(io::Error::new(io::ErrorKind::ConnectionRefused, "tunnel upstream is unavailable")); }
            let (stream, activity) = Traffic::new(stream, Arc::clone(&session.counters), state.idle_timeout, state.bytes_per_second);
            let (sender, connection) = http1::handshake(TokioIo::new(stream)).await.map_err(io::Error::other)?;
            let stop = session.stop.clone();
            let idle = activity.clone();
            transport::submit(&state.jobs, async move {
                tokio::select! {
                    _ = stop.cancelled() => Ok(()),
                    _ = idle.expired() => Err(io::ErrorKind::TimedOut.into()),
                    result = connection.with_upgrades() => result.map_err(io::Error::other),
                }
            })?;
            Ok((sender, request, activity))
        }).await?;
        // The transport's activity deadline also bounds waiting for headers,
        // without imposing a whole-body deadline on large uploads or SSE.
        let mut response = sender.send_request(upstream_request).await.map_err(|_| io::Error::new(io::ErrorKind::ConnectionReset, "tunnel upstream request failed"))?;
        visitor::strip_response(response.headers_mut());
        if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            let Some(visitor_upgrade) = visitor_upgrade else { return Err(invalid("unsolicited upstream upgrade")); };
            if !response.headers().get(header::UPGRADE).is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"websocket")) { return Err(invalid("upstream did not accept a WebSocket upgrade")); }
            let upstream_upgrade = hyper::upgrade::on(&mut response);
            let stop = session.stop.clone();
            transport::submit(&state.jobs, async move {
                let (mut visitor, mut upstream) = transport::deadline(async {
                    let (visitor, upstream) = tokio::try_join!(visitor_upgrade, upstream_upgrade).map_err(io::Error::other)?;
                    Ok((TokioIo::new(visitor), TokioIo::new(upstream)))
                }).await?;
                tokio::select! {
                    _ = stop.cancelled() => Ok(()),
                    _ = activity.expired() => Err(io::ErrorKind::TimedOut.into()),
                    result = tokio::io::copy_bidirectional(&mut visitor, &mut upstream) => result.map(|_| ()),
                }
            })?;
        } else { strip_hop_headers(response.headers_mut(), false); }
        Ok(response.map(Body::new))
    }.await;
    match result {
        Ok(response) => response,
        Err(error) => {
            if let Some(session) = error_session {
                *session.error.lock().await =
                    Some(format!("upstream operation: {:?}", error.kind()));
            }
            failure(&error)
        }
    }
}

fn has_connection_upgrade(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|value| value.trim().eq_ignore_ascii_case("upgrade"))
}
fn strip_hop_headers(headers: &mut HeaderMap, websocket: bool) {
    let names: Vec<_> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(|value| value.trim().to_owned())
        .collect();
    for name in names {
        if !websocket || !name.eq_ignore_ascii_case("upgrade") {
            headers.remove(name);
        }
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
    ] {
        headers.remove(name);
    }
    if websocket {
        headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    } else {
        headers.remove(header::UPGRADE);
    }
}
fn json(value: serde_json::Value) -> io::Result<Response<Body>> {
    let mut result = visitor::response(
        StatusCode::OK,
        serde_json::to_vec(&value).map_err(io::Error::other)?,
    );
    result.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Ok(result)
}
fn failure(error: &io::Error) -> Response<Body> {
    let (status, message) = match error.kind() {
        io::ErrorKind::PermissionDenied => (
            StatusCode::FORBIDDEN,
            "tunnel credential rejected or route stopped",
        ),
        io::ErrorKind::AlreadyExists => (
            StatusCode::CONFLICT,
            "tunnel route registration conflicts with its owner",
        ),
        io::ErrorKind::NotFound => (StatusCode::NOT_FOUND, "tunnel route not found"),
        io::ErrorKind::NotConnected => (
            StatusCode::SERVICE_UNAVAILABLE,
            "tunnel connector is offline",
        ),
        io::ErrorKind::ConnectionRefused | io::ErrorKind::ConnectionReset => {
            (StatusCode::BAD_GATEWAY, "tunnel upstream is unavailable")
        }
        io::ErrorKind::TimedOut => (StatusCode::GATEWAY_TIMEOUT, "tunnel operation timed out"),
        io::ErrorKind::WouldBlock => (
            StatusCode::SERVICE_UNAVAILABLE,
            "tunnel resource capacity reached",
        ),
        io::ErrorKind::InvalidInput => (StatusCode::BAD_REQUEST, "invalid tunnel request"),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "tunnel operation failed"),
    };
    visitor::response(status, message)
}
