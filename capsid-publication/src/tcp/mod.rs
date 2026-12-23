use std::{
    collections::BTreeMap,
    mem::{self, MaybeUninit},
    net::TcpListener as StdTcpListener,
    num::NonZeroU16,
    sync::Arc,
    time::Duration,
};

use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{
    AttemptId, PublishedPort, Validate,
    publication::{Admission, Tcp},
};
use capsid_runtime::Channel;
use socket2::SockRef;
use tokio::{net::TcpStream, sync::Semaphore};
use tokio_util::sync::CancellationToken;

use crate::{
    conversion::to_usize,
    listener::{self, Closing, Listening, PortListener, ServerThread},
    routing::{Backends, ConnectionCount, Connections, Endpoint, Routing, Upstream},
};

const HOLD_INTERVAL: Duration = Duration::from_millis(25);

// Published TCP ports that relay each connection to one routed attempt.
pub struct TcpPorts {
    listeners: Vec<(StdTcpListener, PublishedPort)>,

    bindings: Vec<PublishedPort>,

    connections: Connections,

    limits: Tcp,

    server: Option<ServerThread>,

    closing: Option<Closing>,
}

impl TcpPorts {
    pub fn bind(ports: &[PublishedPort]) -> Result<Self> {
        Ok(Self::from_listeners(listener::bind_all(ports)?))
    }

    // The ports of a service, on the leader's host or at a proxy.
    pub fn serve(ports: &[PublishedPort], limits: &Tcp, routing: Routing) -> Result<Self> {
        let mut ports = Self::bind(ports)?.limited(limits)?;
        ports.start_routed(routing)?;
        Ok(ports)
    }

    fn from_listeners(listeners: Vec<(StdTcpListener, PublishedPort)>) -> Self {
        Self {
            bindings: listeners.iter().map(|(_, port)| port.clone()).collect(),
            listeners,
            connections: Connections::default(),
            limits: Tcp::default(),
            server: None,
            closing: None,
        }
    }

    // Ports of a service share its limit between its replicas.
    pub(crate) fn limited(mut self, limits: &Tcp) -> Result<Self> {
        limits.validate()?;
        self.limits = limits.clone();
        Ok(self)
    }

    pub fn admit(&self, admission: &Admission) {
        self.connections.admit(admission);
    }

    pub fn start(&mut self, channel: Channel, attempt: AttemptId) -> Result<()> {
        let endpoint = Endpoint {
            upstream: Upstream::Guest(channel),
            attempt,
            revision: None,
            ports: self.bindings.clone(),
        };
        self.start_routed(Routing::new(Backends::create(vec![endpoint], None)?))
    }

    pub(crate) fn start_routed(&mut self, routing: Routing) -> Result<()> {
        if self.listeners.is_empty() {
            return Ok(());
        }

        let listeners = mem::take(&mut self.listeners);
        let permits = to_usize(self.limits.max_connections, "TCP connection limit")?;
        let service = Service {
            routing,
            connections: self.connections.clone(),
            limits: self.limits.clone(),
        };
        let (listening, closing) = Listening::pair();
        self.server = Some(ServerThread::spawn(
            "TCP publication service",
            move |stop| serve(listeners, listening, service, permits, stop),
        )?);
        self.closing = Some(closing);
        Ok(())
    }

    // The connections that wait for an attempt, and the open ones of each.
    pub fn load(&self) -> (u32, BTreeMap<AttemptId, u32>) {
        self.connections.snapshot()
    }

    pub fn idle(&self) -> bool {
        let (waiting, active) = self.load();
        waiting == 0 && active.is_empty()
    }

    pub fn listening(&self) -> bool {
        self.closing.is_some()
    }

    // Frees the ports and keeps the connections, those that wait included.
    pub fn stop_listening(&mut self) {
        if let Some(closing) = self.closing.take() {
            closing.close();
        }
    }

    pub fn disable(&self) {
        if let Some(server) = &self.server {
            server.stop();
        }
    }

    pub fn close(&mut self) {
        self.server = None;
        self.closing = None;
        self.listeners.clear();
    }

    pub fn check(&mut self) -> Result<()> {
        self.server.as_mut().map_or(Ok(()), ServerThread::check)
    }
}

#[derive(Clone)]
struct Service {
    routing: Routing,

    connections: Connections,

    limits: Tcp,
}

type Selected = (Endpoint, NonZeroU16, ConnectionCount);

impl Service {
    fn select(&self, binding: &PublishedPort, cursor: &mut usize) -> Option<Selected> {
        let backends = self.routing.read();
        backends
            .candidates(binding, cursor)
            .into_iter()
            .find_map(|(endpoint, port)| {
                let count = self.connections.open(endpoint.attempt)?;
                Some((endpoint.clone(), port, count))
            })
    }

    // Keeps a connection, unread, until an attempt is ready. None if the
    // service does not hold connections, or the client, the time, or the hope
    // for an attempt is gone.
    async fn hold(
        &self,
        stream: &TcpStream,
        binding: &PublishedPort,
        mut cursor: usize,
    ) -> Option<Selected> {
        let _waiting = self.connections.wait(self.limits.max_waiting)?;
        let ready =
            capsid_host::poll_until_async(self.limits.activation_timeout(), HOLD_INTERVAL, || {
                let next = if !self.connections.holding() || closed(stream) {
                    Some(None)
                } else {
                    self.select(binding, &mut cursor).map(Some)
                };
                async move { Ok::<_, Error>(next) }
            })
            .await;
        ready.ok().flatten().flatten()
    }
}

fn closed(stream: &TcpStream) -> bool {
    matches!(
        SockRef::from(stream).peek(&mut [MaybeUninit::uninit()]),
        Ok(0)
    )
}

async fn serve(
    listeners: Vec<(StdTcpListener, PublishedPort)>,
    listening: Listening,
    service: Service,
    permits: usize,
    stop: CancellationToken,
) -> Result<()> {
    let permits = Arc::new(Semaphore::new(permits));
    listener::serve_ports(listeners, listening, |listener, binding| {
        serve_port(
            listener,
            binding,
            service.clone(),
            Arc::clone(&permits),
            stop.clone(),
        )
    })
    .await
}

async fn serve_port(
    listener: PortListener,
    binding: PublishedPort,
    service: Service,
    permits: Arc<Semaphore>,
    stop: CancellationToken,
) -> Result<()> {
    let mut cursor = 0;
    net::serve_with_permits(
        listener,
        permits,
        stop,
        "published TCP connection failed",
        || {},
        move |stream| {
            // Count the selected attempt before a route writer can acknowledge
            // its replacement. Otherwise draining can miss a handshake.
            let selected = service.select(&binding, &mut cursor);
            let (service, binding) = (service.clone(), binding.clone());
            let idle = service.limits.idle_timeout();
            async move {
                let selected = match selected {
                    Some(selected) => Some(selected),
                    None => service.hold(&stream, &binding, cursor).await,
                };
                match selected {
                    Some((endpoint, port, count)) => {
                        forward(stream, endpoint, port, count, idle).await
                    }
                    None => Ok(()),
                }
            }
        },
    )
    .await;
    Ok(())
}

async fn forward(
    mut stream: TcpStream,
    endpoint: Endpoint,
    port: NonZeroU16,
    _count: ConnectionCount,
    idle: Duration,
) -> Result<()> {
    stream.set_nodelay(true)?;
    let mut upstream = endpoint.connect(port).await?;
    Ok(net::relay_framed_within(&mut stream, &mut upstream, idle).await?)
}

#[cfg(test)]
mod tests;
