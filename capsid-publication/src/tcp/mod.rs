use std::{
    collections::BTreeMap, mem, net::TcpListener as StdTcpListener, num::NonZeroU16, sync::Arc,
};

use capsid_error::Result;
use capsid_host::net;
use capsid_model::{AttemptId, PublishedPort, publication::Tcp};
use capsid_protocol::forwarding;
use capsid_runtime::Channel;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Semaphore,
};
use tokio_util::sync::CancellationToken;

use crate::{
    conversion::to_usize,
    listener::{self, ServerThread},
    routing::{Backends, ConnectionCount, Connections, Endpoint, Routing, Upstream},
};

// Published TCP ports that relay each connection to one routed attempt.
pub struct TcpPorts {
    listeners: Vec<(StdTcpListener, PublishedPort)>,
    bindings: Vec<PublishedPort>,
    connections: Connections,
    admitted: usize,
    server: Option<ServerThread>,
}

impl TcpPorts {
    pub fn bind(ports: &[PublishedPort]) -> Result<Self> {
        Ok(Self::from_listeners(listener::bind_all(ports)?))
    }

    fn from_listeners(listeners: Vec<(StdTcpListener, PublishedPort)>) -> Self {
        Self {
            bindings: listeners.iter().map(|(_, port)| port.clone()).collect(),
            listeners,
            connections: Connections::default(),
            // One attempt takes no more than this.
            admitted: forwarding::MAX_CONNECTIONS,
            server: None,
        }
    }

    // Ports of a service share its limit between its replicas.
    pub fn limited(mut self, limits: &Tcp) -> Result<Self> {
        self.admitted = to_usize(limits.max_connections, "TCP connection limit")?;
        Ok(self)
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

    pub fn start_routed(&mut self, routing: Routing) -> Result<()> {
        if self.listeners.is_empty() {
            return Ok(());
        }

        let listeners = mem::take(&mut self.listeners);
        let (connections, admitted) = (self.connections.clone(), self.admitted);
        self.server = Some(ServerThread::spawn(
            "TCP publication service",
            move |stop| serve(listeners, routing, connections, admitted, stop),
        )?);
        Ok(())
    }

    pub fn connections(&self) -> BTreeMap<AttemptId, u32> {
        self.connections.snapshot()
    }

    pub fn disable(&self) {
        if let Some(server) = &self.server {
            server.stop();
        }
    }

    pub fn close(&mut self) {
        self.server = None;
        self.listeners.clear();
    }

    pub fn check(&mut self) -> Result<()> {
        self.server.as_mut().map_or(Ok(()), ServerThread::check)
    }
}

async fn serve(
    listeners: Vec<(StdTcpListener, PublishedPort)>,
    routing: Routing,
    connections: Connections,
    admitted: usize,
    stop: CancellationToken,
) -> Result<()> {
    let permits = Arc::new(Semaphore::new(admitted));
    listener::serve_ports(listeners, |listener, binding| {
        serve_port(
            listener,
            binding,
            routing.clone(),
            connections.clone(),
            Arc::clone(&permits),
            stop.clone(),
        )
    })
    .await
}

async fn serve_port(
    listener: TcpListener,
    binding: PublishedPort,
    routing: Routing,
    connections: Connections,
    permits: Arc<Semaphore>,
    stop: CancellationToken,
) -> Result<()> {
    let mut cursor = 0;
    Ok(net::serve_with_permits(
        listener,
        permits,
        stop,
        "published TCP connection failed",
        || {},
        move |stream| {
            // Count the selected attempt before a route writer can acknowledge
            // its replacement. Otherwise draining can miss a handshake.
            let selected = select(&routing, &binding, &mut cursor, &connections);
            async move {
                match selected {
                    Some((endpoint, port, count)) => forward(stream, endpoint, port, count).await,
                    None => Ok(()),
                }
            }
        },
    )
    .await?)
}

fn select(
    routing: &Routing,
    binding: &PublishedPort,
    cursor: &mut usize,
    connections: &Connections,
) -> Option<(Endpoint, NonZeroU16, ConnectionCount)> {
    let backends = routing.read();
    backends
        .candidates(binding, cursor)
        .into_iter()
        .find_map(|(endpoint, port)| {
            let count = connections.open(endpoint.attempt)?;
            Some((endpoint.clone(), port, count))
        })
}

async fn forward(
    mut stream: TcpStream,
    endpoint: Endpoint,
    port: NonZeroU16,
    _count: ConnectionCount,
) -> Result<()> {
    stream.set_nodelay(true)?;
    let mut upstream = endpoint.connect(port).await?;
    Ok(net::relay_framed(&mut stream, &mut upstream).await?)
}

#[cfg(test)]
mod tests;
