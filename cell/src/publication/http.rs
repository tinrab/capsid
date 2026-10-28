//! Bounded HTTP publishers. Request leases are captured under the route read lock.

use std::collections::BTreeMap;
use std::io;
use std::net::{SocketAddrV4, TcpListener};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::domain::AttemptId;
use crate::network::{Endpoint, Routing};
use crate::ports::PublishedPort;
use crate::workload::{Http, HttpInspection};

type Clock = Arc<Mutex<tokio::time::Instant>>;

mod forward;
#[cfg(test)]
mod tests;
mod transport;

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Policy {
    pub generation: u64,
    pub accepting: bool,
}

pub(super) struct Publications {
    shared: Arc<Shared>,
    stop: CancellationToken,
    worker: Option<JoinHandle<io::Result<()>>>,
}

struct Shared {
    cursor: AtomicUsize,
    limits: Http,
    counts: Mutex<HttpInspection>,
    bodies: Arc<Semaphore>,
    routing: Routing,
}

impl Shared {
    fn lock(&self) -> io::Result<std::sync::MutexGuard<'_, HttpInspection>> {
        self.counts
            .lock()
            .map_err(|_| io::Error::other("HTTP accounting failed"))
    }

    fn failure(&self, category: &'static str) {
        if let Ok(mut counts) = self.counts.lock() {
            let count = counts.failures.entry(category.into()).or_default();
            *count = count.saturating_add(1);
        }
    }

    fn stage_failure(&self, stage: &'static str, kind: io::ErrorKind) {
        self.failure(stage);
        if let Ok(mut counts) = self.counts.lock() {
            counts.last_error = Some(format!("{stage}: {kind:?}"));
        }
    }

    fn admit(self: &Arc<Self>) -> Result<Lease, hyper::StatusCode> {
        let mut counts = self
            .lock()
            .map_err(|_| hyper::StatusCode::SERVICE_UNAVAILABLE)?;
        if !counts.accepting {
            return Err(hyper::StatusCode::SERVICE_UNAVAILABLE);
        }
        if counts.waiting >= self.limits.max_waiting {
            return Err(hyper::StatusCode::TOO_MANY_REQUESTS);
        }
        let body = Arc::clone(&self.bodies)
            .try_acquire_many_owned(self.limits.body_bytes)
            .map_err(|_| hyper::StatusCode::TOO_MANY_REQUESTS)?;
        counts.waiting += 1;
        Ok(Lease {
            clock: None,
            shared: Arc::clone(self),
            attempt: None,
            _body: body,
        })
    }
}

struct Lease {
    clock: Option<Clock>,
    shared: Arc<Shared>,
    attempt: Option<AttemptId>,
    _body: OwnedSemaphorePermit,
}

impl Lease {
    fn select(
        &mut self,
        binding: &PublishedPort,
        cursor: &mut usize,
    ) -> io::Result<Option<(Endpoint, std::num::NonZeroU16)>> {
        let routing = self
            .shared
            .routing
            .read()
            .map_err(|_| io::Error::other("HTTP route lock failed"))?;
        let mut counts = self.shared.lock()?;
        if !counts.accepting {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "HTTP service is paused or removing",
            ));
        }
        if counts.active.values().sum::<u32>() >= self.shared.limits.max_active {
            return Ok(None);
        }
        let mut selected = None;
        for _ in 0..crate::network::MAX_ROUTED_ATTEMPTS {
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

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(clock) = &self.clock
            && let Ok(mut deadline) = clock.lock()
        {
            *deadline = (*deadline).min(
                tokio::time::Instant::now()
                    + Duration::from_millis(self.shared.limits.header_timeout_ms),
            );
        }
        if let Ok(mut counts) = self.shared.counts.lock() {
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
}

impl Publications {
    pub(super) fn bind(
        ports: &[PublishedPort],
        limits: &Http,
        routing: Routing,
    ) -> io::Result<Self> {
        limits.validate()?;
        let mut listeners = Vec::new();
        for port in ports {
            let address = SocketAddrV4::new(port.bind_address, port.host_port.get());
            let socket = socket2::Socket::new(
                socket2::Domain::IPV4,
                socket2::Type::STREAM,
                Some(socket2::Protocol::TCP),
            )?;
            socket.set_reuse_address(true)?;
            socket.bind(&address.into())?;
            socket.listen(128)?;
            socket.set_nonblocking(true)?;
            listeners.push((TcpListener::from(socket), port.clone()));
        }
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
        let stop = CancellationToken::new();
        let owner = Arc::clone(&shared);
        let cancellation = stop.clone();
        let worker = thread::Builder::new()
            .name("http-publications".into())
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(serve(listeners, owner, cancellation))
            })?;
        Ok(Self {
            shared,
            stop,
            worker: Some(worker),
        })
    }

    pub(super) fn policy(&self, policy: &Policy) -> io::Result<()> {
        let mut counts = self.shared.lock()?;
        counts.policy_generation = policy.generation;
        counts.accepting = policy.accepting;
        Ok(())
    }

    pub(super) fn snapshot(&self) -> io::Result<HttpInspection> {
        Ok(self.shared.lock()?.clone())
    }

    pub(super) fn check(&mut self) -> io::Result<()> {
        if self
            .worker
            .as_ref()
            .is_some_and(|worker| worker.is_finished())
        {
            if let Some(worker) = self.worker.take() {
                worker
                    .join()
                    .map_err(|_| io::Error::other("HTTP publisher thread failed"))??;
            }
            return Err(io::Error::other("HTTP publisher stopped unexpectedly"));
        }
        Ok(())
    }
}

impl Drop for Publications {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

async fn serve(
    listeners: Vec<(TcpListener, PublishedPort)>,
    shared: Arc<Shared>,
    stop: CancellationToken,
) -> io::Result<()> {
    let connections = Arc::new(Semaphore::new(shared.limits.max_connections as usize));
    let mut tasks = JoinSet::new();
    while !stop.is_cancelled() {
        for (listener, binding) in &listeners {
            match listener.accept() {
                Ok((stream, _)) => {
                    let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
                        shared.failure("connection_limit");
                        continue;
                    };
                    stream.set_nonblocking(true)?;
                    stream.set_nodelay(true)?;
                    let stream = tokio::net::TcpStream::from_std(stream)?;
                    let owner = Arc::clone(&shared);
                    let binding = binding.clone();
                    let cancel = stop.clone();
                    tasks.spawn(async move {
                        let _permit = permit;
                        let clock = Arc::new(Mutex::new(tokio::time::Instant::now() + Duration::from_millis(owner.limits.header_timeout_ms)));
                        let service = hyper::service::service_fn(|request| {
                            forward::request(Arc::clone(&owner), binding.clone(), Arc::clone(&clock), request)
                        });
                        let mut builder = hyper::server::conn::http1::Builder::new();
                        builder.timer(hyper_util::rt::TokioTimer::new())
                            .header_read_timeout(Duration::from_millis(owner.limits.header_timeout_ms))
                            .max_headers(64).max_buf_size(owner.limits.header_bytes as usize).half_close(false);
                        let connection = builder.serve_connection(hyper_util::rt::TokioIo::new(stream), service);
                        tokio::pin!(connection);
                        let mut timer = tokio::time::interval(Duration::from_millis(20));
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                result = &mut connection => { if result.is_err() { owner.failure("connection_closed"); } break; },
                                _ = timer.tick() => {
                                    if clock.lock().is_ok_and(|deadline| tokio::time::Instant::now() >= *deadline) {
                                        owner.failure("connection_deadline");
                                        break;
                                    }
                                }
                            }
                        }
                    });
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                Err(error) => return Err(error),
            }
        }
        while let Some(result) = tasks.try_join_next() {
            result.map_err(|_| io::Error::other("HTTP connection task failed"))?;
        }
        tokio::select! { _ = stop.cancelled() => {}, _ = tokio::time::sleep(Duration::from_millis(10)) => {} }
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    Ok(())
}
