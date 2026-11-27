mod forward;

use std::{
    collections::BTreeMap,
    net::TcpListener as StdTcpListener,
    num::NonZeroU16,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use cell_model::{
    AttemptId, PublishedPort,
    publication::{Http, HttpInspection},
};
use hyper::{StatusCode, server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::{Deserialize, Serialize};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use super::{
    listener::{self, ServerThread},
    routing::{Endpoint, MAX_ROUTED_ATTEMPTS, Routing},
};
use crate::{
    error::{Error, Result},
    host::lock,
};

type Clock = Arc<Mutex<Instant>>;

const MAX_HEADERS: usize = 64;
const DEADLINE_CHECK_INTERVAL: Duration = Duration::from_millis(20);

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Policy {
    pub generation: u64,
    pub accepting: bool,
}

// Why the HTTP publisher refused or lost a request, as counted in its inspection.
#[derive(Clone, Copy)]
pub(crate) enum Failure {
    ConnectionLimit,
    ConnectionClosed,
    ConnectionDeadline,
    HttpVersion,
    HttpUpgrade,
    OriginFormRequired,
    BodyLimit,
    Admission,
    RequestBody,
    BodyTimeout,
    ServiceUnavailable,
    ActivationTimeout,
    RequestTrailers,
    UpstreamFailed,
    UpstreamTimeout,
    GuestHandshake,
    HttpHandshake,
    InvalidHeaders,
    UpstreamDriver,
    UpstreamCanceled,
    UpstreamIncomplete,
    UpstreamParse,
    UpstreamRequest,
    UpstreamClosed,
    UpstreamHeaders,
    UpstreamBody,
    ResponseTimeout,
}

impl Failure {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ConnectionLimit => "connection_limit",
            Self::ConnectionClosed => "connection_closed",
            Self::ConnectionDeadline => "connection_deadline",
            Self::HttpVersion => "http_version",
            Self::HttpUpgrade => "http_upgrade",
            Self::OriginFormRequired => "origin_form_required",
            Self::BodyLimit => "body_limit",
            Self::Admission => "admission",
            Self::RequestBody => "request_body",
            Self::BodyTimeout => "body_timeout",
            Self::ServiceUnavailable => "service_unavailable",
            Self::ActivationTimeout => "activation_timeout",
            Self::RequestTrailers => "request_trailers",
            Self::UpstreamFailed => "upstream_failed",
            Self::UpstreamTimeout => "upstream_timeout",
            Self::GuestHandshake => "guest_handshake",
            Self::HttpHandshake => "http_handshake",
            Self::InvalidHeaders => "invalid_headers",
            Self::UpstreamDriver => "upstream_driver",
            Self::UpstreamCanceled => "upstream_canceled",
            Self::UpstreamIncomplete => "upstream_incomplete",
            Self::UpstreamParse => "upstream_parse",
            Self::UpstreamRequest => "upstream_request",
            Self::UpstreamClosed => "upstream_closed",
            Self::UpstreamHeaders => "upstream_headers",
            Self::UpstreamBody => "upstream_body",
            Self::ResponseTimeout => "response_timeout",
        }
    }
}

// Published HTTP ports that hold requests while the service scales from zero
// and route each one to a ready attempt.
pub(crate) struct HttpPorts {
    shared: Arc<Shared>,
    server: ServerThread,
}

struct Shared {
    cursor: AtomicUsize,
    limits: Http,
    counts: Mutex<HttpInspection>,
    bodies: Arc<Semaphore>,
    routing: Routing,
}

impl Shared {
    fn counts(&self) -> MutexGuard<'_, HttpInspection> {
        lock(&self.counts)
    }

    fn failure(&self, failure: Failure) {
        let mut counts = self.counts();
        let count = counts.failures.entry(failure.as_str().into()).or_default();
        *count = count.saturating_add(1);
    }

    fn stage_failure(&self, failure: Failure, error: &Error) {
        self.failure(failure);
        self.counts().last_error = Some(format!("{}: {:?}", failure.as_str(), error.category()));
    }

    fn admit(self: &Arc<Self>) -> Result<Admission, StatusCode> {
        let mut counts = self.counts();
        if !counts.accepting {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }

        if counts.waiting >= self.limits.max_waiting {
            return Err(StatusCode::TOO_MANY_REQUESTS);
        }

        let body = Arc::clone(&self.bodies)
            .try_acquire_many_owned(self.limits.body_bytes)
            .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
        counts.waiting += 1;
        Ok(Admission {
            clock: None,
            shared: Arc::clone(self),
            attempt: None,
            _body: body,
        })
    }
}

// A request admitted by the publisher: counted as waiting until it selects an
// attempt, then as active against that attempt.
struct Admission {
    clock: Option<Clock>,
    shared: Arc<Shared>,
    attempt: Option<AttemptId>,
    _body: OwnedSemaphorePermit,
}

impl Admission {
    fn select(
        &mut self,
        binding: &PublishedPort,
        cursor: &mut usize,
    ) -> Result<Option<(Endpoint, NonZeroU16)>> {
        let routing = self.shared.routing.read();
        let mut counts = self.shared.counts();
        if !counts.accepting {
            return Err(Error::denied("HTTP service is paused or removing"));
        }

        if counts.active.values().sum::<u32>() >= self.shared.limits.max_active {
            return Ok(None);
        }

        let mut selected = None;
        for _ in 0..MAX_ROUTED_ATTEMPTS {
            let Some((endpoint, port)) = routing.select(binding, cursor) else {
                break;
            };
            if counts.active.get(&endpoint.attempt).copied().unwrap_or(0)
                < cell_protocol::forwarding::MAX_CONNECTIONS as u32
            {
                selected = Some((endpoint, port));
                break;
            }
        }

        let Some((endpoint, port)) = selected else {
            return Ok(None);
        };
        // The route writer cannot acknowledge withdrawal until this lease is counted.
        counts.waiting -= 1;
        *counts.active.entry(endpoint.attempt).or_default() += 1;
        self.attempt = Some(endpoint.attempt);
        Ok(Some((endpoint.clone(), port)))
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        if let Some(clock) = &self.clock {
            let mut deadline = lock(clock);
            *deadline = (*deadline)
                .min(Instant::now() + Duration::from_millis(self.shared.limits.header_timeout_ms));
        }

        let mut counts = self.shared.counts();
        match self.attempt {
            Some(attempt) => {
                if let Some(count) = counts.active.get_mut(&attempt) {
                    *count -= 1;
                    if *count == 0 {
                        counts.active.remove(&attempt);
                    }
                }
            }
            None => counts.waiting -= 1,
        }
    }
}

impl HttpPorts {
    pub(crate) fn bind(ports: &[PublishedPort], limits: &Http, routing: Routing) -> Result<Self> {
        limits.validate()?;
        let listeners = ports
            .iter()
            .map(|port| Ok((listener::bind(port)?, port.clone())))
            .collect::<Result<Vec<_>>>()?;
        let shared = Arc::new(Shared {
            cursor: AtomicUsize::new(0),
            limits: limits.clone(),
            counts: Mutex::new(HttpInspection {
                limits: limits.clone(),
                policy_generation: 0,
                accepting: false,
                waiting: 0,
                active: BTreeMap::new(),
                failures: BTreeMap::new(),
                last_error: None,
            }),
            bodies: Arc::new(Semaphore::new(limits.buffer_bytes as usize)),
            routing,
        });
        let owner = Arc::clone(&shared);
        let server = ServerThread::spawn("HTTP publication service", move |stop| {
            serve(listeners, owner, stop)
        })?;
        Ok(Self { shared, server })
    }

    pub(crate) fn policy(&self, policy: &Policy) {
        let mut counts = self.shared.counts();
        counts.policy_generation = policy.generation;
        counts.accepting = policy.accepting;
    }

    pub(crate) fn snapshot(&self) -> HttpInspection {
        self.shared.counts().clone()
    }

    pub(crate) fn check(&mut self) -> Result<()> {
        self.server.check()
    }
}

async fn serve(
    listeners: Vec<(StdTcpListener, PublishedPort)>,
    shared: Arc<Shared>,
    stop: CancellationToken,
) -> Result<()> {
    let connections = Arc::new(Semaphore::new(shared.limits.max_connections as usize));
    let mut ports = JoinSet::new();
    for (listener, binding) in listeners {
        ports.spawn(serve_port(
            TcpListener::from_std(listener)?,
            binding,
            Arc::clone(&shared),
            Arc::clone(&connections),
            stop.clone(),
        ));
    }

    while let Some(joined) = ports.join_next().await {
        joined??;
    }
    Ok(())
}

async fn serve_port(
    listener: TcpListener,
    binding: PublishedPort,
    shared: Arc<Shared>,
    connections: Arc<Semaphore>,
    stop: CancellationToken,
) -> Result<()> {
    let mut tasks = JoinSet::new();
    let result = loop {
        tokio::select! {
            () = stop.cancelled() => break Ok(()),
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
            accepted = listener.accept() => {
                let stream = match accepted {
                    Ok((stream, _)) => stream,
                    Err(error) => break Err(error.into()),
                };
                let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
                    shared.failure(Failure::ConnectionLimit);
                    continue;
                };
                tasks.spawn(connection(
                    stream,
                    Arc::clone(&shared),
                    binding.clone(),
                    permit,
                    stop.clone(),
                ));
            }
        }
    };
    tasks.shutdown().await;
    result
}

async fn connection(
    stream: TcpStream,
    shared: Arc<Shared>,
    binding: PublishedPort,
    _permit: OwnedSemaphorePermit,
    stop: CancellationToken,
) {
    if stream.set_nodelay(true).is_err() {
        shared.failure(Failure::ConnectionClosed);
        return;
    }

    let header_timeout = Duration::from_millis(shared.limits.header_timeout_ms);
    let clock: Clock = Arc::new(Mutex::new(Instant::now() + header_timeout));
    let service = service_fn(|request| {
        forward::request(
            Arc::clone(&shared),
            binding.clone(),
            Arc::clone(&clock),
            request,
        )
    });
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(header_timeout)
        .max_headers(MAX_HEADERS)
        .max_buf_size(shared.limits.header_bytes as usize)
        .half_close(false);
    let serving = builder.serve_connection(TokioIo::new(stream), service);
    tokio::pin!(serving);
    let mut timer = tokio::time::interval(DEADLINE_CHECK_INTERVAL);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            result = &mut serving => {
                if result.is_err() {
                    shared.failure(Failure::ConnectionClosed);
                }
                return;
            }
            _ = timer.tick() => {
                if Instant::now() >= *lock(&clock) {
                    shared.failure(Failure::ConnectionDeadline);
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
