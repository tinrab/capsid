//! Explicit TCP publications owned by a VM's independent supervisor.

use cell_protocol::{
    forwarding::{self, Connections, Request, Response},
    read_frame, write_frame,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    net::{SocketAddrV4, TcpListener},
    num::NonZeroU16,
    path::PathBuf,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use crate::{domain::AttemptId, host, ports::PublishedPort, workload::MAX_REPLICAS};

/// Listener reservations survive daemon loss and are released by their supervisor.
pub(crate) struct Publications {
    listeners: Arc<Vec<(TcpListener, PublishedPort)>>,
    activity: Arc<Mutex<BTreeMap<AttemptId, u32>>>,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<io::Result<()>>>,
}

#[derive(Clone)]
pub(crate) struct Endpoint {
    pub destination: Destination,
    pub attempt: AttemptId,
    pub ports: Vec<PublishedPort>,
}

#[derive(Clone)]
pub(crate) enum Destination {
    Local(PathBuf),
    Remote(crate::cluster::ingress::Remote),
}

/// Bound ready attempts independently of connection-worker admission.
pub(crate) const MAX_ROUTED_ATTEMPTS: usize = MAX_REPLICAS as usize;

#[derive(Default)]
pub(crate) struct Backends {
    endpoints: Vec<Endpoint>,
}

impl Backends {
    pub(crate) fn has_remote(&self) -> bool {
        self.endpoints
            .iter()
            .any(|endpoint| matches!(endpoint.destination, Destination::Remote(_)))
    }
    pub fn create(endpoints: Vec<Endpoint>) -> io::Result<Self> {
        if endpoints.len() > MAX_ROUTED_ATTEMPTS {
            return Err(io::Error::other("too many ready routing targets"));
        }
        let mut attempts = BTreeSet::new();
        for endpoint in &endpoints {
            if !attempts.insert(endpoint.attempt) {
                return Err(io::Error::other("duplicate VM attempt in routing targets"));
            }
            crate::ports::validate(&endpoint.ports)?;
        }
        Ok(Self { endpoints })
    }

    pub(crate) fn select(
        &self,
        binding: &PublishedPort,
        cursor: &mut usize,
    ) -> Option<(&Endpoint, NonZeroU16)> {
        let port = |endpoint: &Endpoint| {
            endpoint
                .ports
                .iter()
                .find(|port| {
                    port.bind_address == binding.bind_address && port.host_port == binding.host_port
                })
                .map(|port| port.guest_port)
        };
        let count = self
            .endpoints
            .iter()
            .filter(|endpoint| port(endpoint).is_some())
            .count();
        if count == 0 {
            return None;
        }
        let selected = *cursor % count;
        *cursor = cursor.wrapping_add(1);
        self.endpoints
            .iter()
            .filter_map(|endpoint| port(endpoint).map(|port| (endpoint, port)))
            .nth(selected)
    }
}

pub(crate) type Routing = Arc<RwLock<Backends>>;

struct ConnectionCount {
    activity: Arc<Mutex<BTreeMap<AttemptId, u32>>>,
    attempt: AttemptId,
}

impl ConnectionCount {
    fn create(
        activity: Arc<Mutex<BTreeMap<AttemptId, u32>>>,
        attempt: AttemptId,
    ) -> io::Result<Self> {
        *activity
            .lock()
            .map_err(|_| io::Error::other("connection accounting failed"))?
            .entry(attempt)
            .or_default() += 1;
        Ok(Self { activity, attempt })
    }
}

impl Drop for ConnectionCount {
    fn drop(&mut self) {
        if let Ok(mut activity) = self.activity.lock()
            && let Some(count) = activity.get_mut(&self.attempt)
        {
            *count -= 1;
            if *count == 0 {
                activity.remove(&self.attempt);
            }
        }
    }
}

impl Publications {
    pub fn bind(ports: &[PublishedPort]) -> io::Result<Self> {
        let mut listeners = Vec::new();
        for port in ports {
            let address = SocketAddrV4::new(port.bind_address, port.host_port.get());
            let socket = socket2::Socket::new(
                socket2::Domain::IPV4,
                socket2::Type::STREAM,
                Some(socket2::Protocol::TCP),
            )?;
            socket.set_reuse_address(true)?;
            socket.bind(&address.into()).map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("cannot publish TCP {address}: {error}"),
                )
            })?;
            socket.listen(128)?;
            socket.set_nonblocking(true)?;
            listeners.push((TcpListener::from(socket), port.clone()));
        }
        Ok(Self {
            listeners: Arc::new(listeners),
            activity: Arc::new(Mutex::new(BTreeMap::new())),
            stop: Arc::new(AtomicBool::new(false)),
            worker: None,
        })
    }

    pub fn start(&mut self, socket: PathBuf, attempt: AttemptId) -> io::Result<()> {
        let ports = self
            .listeners
            .iter()
            .map(|(_, port)| port.clone())
            .collect();
        self.start_routed(Arc::new(RwLock::new(Backends::create(vec![Endpoint {
            destination: Destination::Local(socket),
            attempt,
            ports,
        }])?)))
    }

    pub fn connections(&self) -> io::Result<BTreeMap<AttemptId, u32>> {
        self.activity
            .lock()
            .map(|values| values.clone())
            .map_err(|_| io::Error::other("connection accounting failed"))
    }

    pub fn start_routed(&mut self, routing: Routing) -> io::Result<()> {
        if self.listeners.is_empty() {
            return Ok(());
        }
        let listeners = Arc::clone(&self.listeners);
        let stop = Arc::clone(&self.stop);
        let activity = Arc::clone(&self.activity);
        self.worker = Some(
            thread::Builder::new()
                .name("tcp-publications".into())
                .stack_size(256 * 1024)
                .spawn(move || {
                    let mut connections = Connections::default();
                    let mut cursors = vec![0usize; listeners.len()];
                    while !stop.load(Ordering::Acquire) {
                        for ((listener, binding), cursor) in listeners.iter().zip(&mut cursors) {
                            match listener.accept() {
                                Ok((stream, _)) => {
                                    let selection = routing
                                        .read()
                                        .map_err(|_| io::Error::other("routing state failed"))?;
                                    let Some((endpoint, port)) = selection.select(binding, cursor)
                                    else {
                                        continue;
                                    };
                                    let count = ConnectionCount::create(
                                        Arc::clone(&activity),
                                        endpoint.attempt,
                                    )?;
                                    // Count the old target before a route writer can acknowledge
                                    // its replacement. Otherwise draining can miss a handshake.
                                    let endpoint = endpoint.clone();
                                    drop(selection);
                                    connections.spawn(move |stop| {
                                        let _count = count;
                                        let attempt = endpoint.attempt;
                                        stream.set_nodelay(true)?;
                                        let guest = match endpoint.destination {
                                            Destination::Remote(remote) => {
                                                remote.connect(port, Arc::clone(&stop))?.into()
                                            }
                                            Destination::Local(socket) => {
                                                let mut guest = host::connect_vsock(
                                                    &socket,
                                                    forwarding::PORT,
                                                    forwarding::CONNECT_TIMEOUT,
                                                )?;
                                                write_frame(
                                                    &mut guest,
                                                    &Request {
                                                        version: forwarding::VERSION,
                                                        attempt: attempt.to_string(),
                                                        port,
                                                    },
                                                )?;
                                                let response: Response = read_frame(&mut guest)?;
                                                if response.version != forwarding::VERSION
                                                    || response.attempt != attempt.to_string()
                                                    || !response.accepted
                                                {
                                                    return Err(io::Error::other(
                                                        "guest TCP forwarding was rejected",
                                                    ));
                                                }
                                                guest.into_socket()
                                            }
                                        };
                                        forwarding::relay(stream.into(), guest, stop)
                                    })?;
                                }
                                Err(error)
                                    if matches!(
                                        error.kind(),
                                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                                    ) => {}
                                Err(error) => return Err(error),
                            }
                        }
                        thread::sleep(Duration::from_millis(10));
                    }
                    Ok(())
                })?,
        );
        Ok(())
    }

    pub fn disable(&self) {
        self.stop.store(true, Ordering::Release);
    }

    pub fn close(&mut self) {
        self.disable();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
        self.listeners = Arc::new(Vec::new());
    }

    pub fn check(&mut self) -> io::Result<()> {
        if self
            .worker
            .as_ref()
            .is_some_and(|worker| worker.is_finished())
            && !self.stop.load(Ordering::Acquire)
        {
            let result = self
                .worker
                .take()
                .ok_or_else(|| io::Error::other("missing TCP service"))?
                .join()
                .map_err(|_| io::Error::other("TCP publication service panicked"))?;
            return result.and(Err(io::Error::other("TCP publication service exited")));
        }
        Ok(())
    }
}

impl Drop for Publications {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests;
