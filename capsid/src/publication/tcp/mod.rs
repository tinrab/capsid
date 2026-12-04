use std::{collections::BTreeMap, net::TcpListener as StdTcpListener, num::NonZeroU16, sync::Arc};

use capsid_host::net;
use capsid_model::{AttemptId, PublishedPort};
use capsid_protocol::forwarding;
use capsid_vmm::Channel;
use tokio::{net::TcpListener, sync::Semaphore, task::JoinSet};
use tokio_util::sync::CancellationToken;

use super::{
    listener::{self, ServerThread},
    routing::{Backends, ConnectionCount, Connections, Endpoint, Routing, Upstream},
};
use capsid_error::Result;

// Published TCP ports that relay each connection to one routed attempt.
pub(crate) struct TcpPorts {
    listeners: Vec<(StdTcpListener, PublishedPort)>,
    bindings: Vec<PublishedPort>,
    connections: Connections,
    server: Option<ServerThread>,
}

impl TcpPorts {
    pub(crate) fn bind(ports: &[PublishedPort]) -> Result<Self> {
        let listeners = ports
            .iter()
            .map(|port| Ok((listener::bind(port)?, port.clone())))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self::from_listeners(listeners))
    }

    fn from_listeners(listeners: Vec<(StdTcpListener, PublishedPort)>) -> Self {
        Self {
            bindings: listeners.iter().map(|(_, port)| port.clone()).collect(),
            listeners,
            connections: Connections::default(),
            server: None,
        }
    }

    pub(crate) fn start(&mut self, channel: Channel, attempt: AttemptId) -> Result<()> {
        let endpoint = Endpoint {
            upstream: Upstream::Local(channel),
            attempt,
            ports: self.bindings.clone(),
        };
        self.start_routed(Routing::create(Backends::create(vec![endpoint])?))
    }

    pub(crate) fn start_routed(&mut self, routing: Routing) -> Result<()> {
        if self.listeners.is_empty() {
            return Ok(());
        }

        let listeners = std::mem::take(&mut self.listeners);
        let connections = self.connections.clone();
        self.server = Some(ServerThread::spawn(
            "TCP publication service",
            move |stop| serve(listeners, routing, connections, stop),
        )?);
        Ok(())
    }

    pub(crate) fn connections(&self) -> BTreeMap<AttemptId, u32> {
        self.connections.snapshot()
    }

    pub(crate) fn disable(&self) {
        if let Some(server) = &self.server {
            server.stop();
        }
    }

    pub(crate) fn close(&mut self) {
        self.server = None;
        self.listeners.clear();
    }

    pub(crate) fn check(&mut self) -> Result<()> {
        self.server.as_mut().map_or(Ok(()), ServerThread::check)
    }
}

async fn serve(
    listeners: Vec<(StdTcpListener, PublishedPort)>,
    routing: Routing,
    connections: Connections,
    stop: CancellationToken,
) -> Result<()> {
    let permits = Arc::new(Semaphore::new(forwarding::MAX_CONNECTIONS));
    let mut ports = JoinSet::new();
    for (listener, binding) in listeners {
        ports.spawn(serve_port(
            TcpListener::from_std(listener)?,
            binding,
            routing.clone(),
            connections.clone(),
            Arc::clone(&permits),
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
    let (endpoint, port) = backends.select(binding, cursor)?;
    Some((endpoint.clone(), port, connections.open(endpoint.attempt)))
}

async fn forward(
    mut stream: tokio::net::TcpStream,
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
