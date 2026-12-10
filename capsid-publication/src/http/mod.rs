mod forward;

use std::{
    collections::BTreeMap,
    net::TcpListener as StdTcpListener,
    num::NonZeroU16,
    sync::{Arc, Mutex, MutexGuard, atomic::AtomicUsize},
    time::Duration,
};

use capsid_core::sync::lock;
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{
    AttemptId, PublishedPort, Validate,
    publication::{Admission, Failure, Http, HttpInspection},
};
use capsid_protocol::forwarding;
use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{self, Instant},
};
use tokio_util::sync::CancellationToken;

use crate::{
    conversion::{to_u32, to_usize},
    listener::{self, ServerThread},
    routing::{Endpoint, Routing},
};

type Clock = Arc<Mutex<Instant>>;

const MAX_HEADERS: usize = 64;
const DEADLINE_CHECK_INTERVAL: Duration = Duration::from_millis(20);

// Published HTTP ports that hold requests while the service scales from zero
// and route each one to a ready attempt.
pub struct HttpPorts {
    shared: Arc<Shared>,
    server: ServerThread,
}

struct Shared {
    cursor: AtomicUsize,
    limits: Http,
    sizes: Sizes,
    counts: Mutex<HttpInspection>,
    bodies: Arc<Semaphore>,
    routing: Routing,
}

// The limits that size buffers and semaphores, converted once.
struct Sizes {
    header_bytes: usize,
    body_bytes: usize,
    connections: usize,
    target_connections: u32,
}

impl Sizes {
    fn of(limits: &Http) -> Result<Self> {
        Ok(Self {
            header_bytes: to_usize(limits.header_bytes, "HTTP header limit")?,
            body_bytes: to_usize(limits.body_bytes, "HTTP body limit")?,
            connections: to_usize(limits.max_connections, "HTTP connection limit")?,
            target_connections: to_u32(forwarding::MAX_CONNECTIONS, "target connection limit")?,
        })
    }
}

impl Shared {
    fn counts(&self) -> MutexGuard<'_, HttpInspection> {
        lock(&self.counts)
    }

    fn failure(&self, failure: Failure) {
        let mut counts = self.counts();
        let count = counts.failures.entry(failure).or_default();
        *count = count.saturating_add(1);
    }

    fn stage_failure(&self, failure: Failure, error: &Error) {
        self.failure(failure);
        self.counts().last_error = Some(format!(
            "{}: {}",
            failure.as_str(),
            error.category().as_str()
        ));
    }

    // Reserves `body` bytes until the attempt has answered.
    fn admit(self: &Arc<Self>, body: u32) -> Result<Admitted, Failure> {
        let mut counts = self.counts();
        if !counts.admission.hold {
            return Err(Failure::ServiceUnavailable);
        }

        if counts.waiting >= self.limits.max_waiting {
            return Err(Failure::Admission);
        }

        let body = Arc::clone(&self.bodies)
            .try_acquire_many_owned(body)
            .map_err(|_| Failure::Admission)?;
        counts.waiting += 1;
        Ok(Admitted {
            clock: None,
            shared: Arc::clone(self),
            attempt: None,
            body: Some(body),
        })
    }
}

// A request admitted by the publisher: counted as waiting until it selects an
// attempt, then as active against that attempt.
struct Admitted {
    clock: Option<Clock>,
    shared: Arc<Shared>,
    attempt: Option<AttemptId>,
    body: Option<OwnedSemaphorePermit>,
}

impl Admitted {
    fn select(
        &mut self,
        binding: &PublishedPort,
        cursor: &mut usize,
    ) -> Result<Option<(Endpoint, NonZeroU16)>, Failure> {
        let routing = self.shared.routing.read();
        let mut counts = self.shared.counts();
        if !counts.admission.hold {
            return Err(Failure::ServiceUnavailable);
        }

        if counts.active.values().sum::<u32>() >= self.shared.limits.max_active {
            return Ok(None);
        }

        // The first candidate with room; the split's other revision follows
        // the chosen one, so a busy canary falls through to it.
        let selected = routing
            .candidates(binding, cursor)
            .into_iter()
            .find(|(endpoint, _)| {
                counts.active.get(&endpoint.attempt).copied().unwrap_or(0)
                    < self.shared.sizes.target_connections
            });
        let Some((endpoint, port)) = selected else {
            // Those that are ready but busy will have room again.
            if counts.admission.full && routing.is_empty() {
                return Err(Failure::NoRoom);
            }
            return Ok(None);
        };
        // The route writer cannot acknowledge withdrawal until this lease is counted.
        counts.waiting -= 1;
        *counts.active.entry(endpoint.attempt).or_default() += 1;
        self.attempt = Some(endpoint.attempt);
        Ok(Some((endpoint.clone(), port)))
    }
}

impl Drop for Admitted {
    fn drop(&mut self) {
        if let Some(clock) = &self.clock {
            let mut deadline = lock(clock);
            *deadline = (*deadline).min(Instant::now() + self.shared.limits.header_timeout());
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
        let listeners = listener::bind_all(ports)?;
        let shared = Arc::new(Shared {
            cursor: AtomicUsize::new(0),
            limits: limits.clone(),
            sizes: Sizes::of(limits)?,
            counts: Mutex::new(HttpInspection {
                limits: limits.clone(),
                admission: Admission::default(),
                waiting: 0,
                active: BTreeMap::new(),
                failures: BTreeMap::new(),
                last_error: None,
            }),
            bodies: Arc::new(Semaphore::new(to_usize(
                limits.buffer_bytes,
                "HTTP buffer limit",
            )?)),
            routing,
        });
        let owner = Arc::clone(&shared);
        let server = ServerThread::spawn("HTTP publication service", move |stop| {
            serve(listeners, owner, stop)
        })?;
        Ok(Self { shared, server })
    }

    pub(crate) fn admit(&self, admission: &Admission) {
        self.shared.counts().admission.clone_from(admission);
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
    let connections = Arc::new(Semaphore::new(shared.sizes.connections));
    listener::serve_ports(listeners, |listener, binding| {
        serve_port(
            listener,
            binding,
            Arc::clone(&shared),
            Arc::clone(&connections),
            stop.clone(),
        )
    })
    .await
}

async fn serve_port(
    listener: TcpListener,
    binding: PublishedPort,
    shared: Arc<Shared>,
    connections: Arc<Semaphore>,
    stop: CancellationToken,
) -> Result<()> {
    let limited = Arc::clone(&shared);
    Ok(net::serve_with_permits(
        listener,
        connections,
        stop,
        "published HTTP connection failed",
        move || limited.failure(Failure::ConnectionLimit),
        move |stream| {
            let shared = Arc::clone(&shared);
            let binding = binding.clone();
            async move {
                connection(stream, shared, binding).await;
                Ok::<_, Error>(())
            }
        },
    )
    .await?)
}

async fn connection(stream: TcpStream, shared: Arc<Shared>, binding: PublishedPort) {
    if stream.set_nodelay(true).is_err() {
        shared.failure(Failure::ConnectionClosed);
        return;
    }

    let header_timeout = shared.limits.header_timeout();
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
        .max_buf_size(shared.sizes.header_bytes)
        .half_close(false);
    let serving = builder
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades();
    tokio::pin!(serving);
    let mut timer = time::interval(DEADLINE_CHECK_INTERVAL);
    loop {
        tokio::select! {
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
