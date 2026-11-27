use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
    path::Path,
    pin::Pin,
    sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard},
};

use cell_client::Attachment;
use cell_host::lock;
use cell_model::{
    AttemptId, NodeId, PublishedPort, WorkloadId, publication::PublicationTarget,
    workload::MAX_REPLICAS,
};

use crate::{
    error::{Error, Result},
    runtime::Channel,
};

pub(crate) const MAX_ROUTED_ATTEMPTS: usize = MAX_REPLICAS as usize;

// One ready attempt that published connections may be routed to.
#[derive(Clone)]
pub(crate) struct Endpoint {
    pub upstream: Upstream,
    pub attempt: AttemptId,
    pub ports: Vec<PublishedPort>,
}

pub(crate) type Connecting<'a> = Pin<Box<dyn Future<Output = Result<Attachment>> + Send + 'a>>;

// A route to a published port on another worker.
pub(crate) trait RemoteUpstream: Send + Sync {
    fn connect(&self, port: NonZeroU16) -> Connecting<'_>;
}

// Opens routes to attempts on other workers; the cluster implements it, so the
// publication data plane does not depend on the cluster.
pub(crate) trait RemoteConnector {
    fn open(
        &self,
        root: &Path,
        workload: WorkloadId,
        target: &PublicationTarget,
        node: NodeId,
    ) -> Result<Arc<dyn RemoteUpstream>>;
}

#[derive(Clone)]
pub(crate) enum Upstream {
    Local(Channel),
    Remote(Arc<dyn RemoteUpstream>),
}

impl Endpoint {
    pub(crate) async fn connect(&self, port: NonZeroU16) -> Result<Attachment> {
        match &self.upstream {
            Upstream::Local(channel) => Ok(Box::new(
                channel.connect_forwarding(self.attempt, port).await?,
            )),
            Upstream::Remote(remote) => remote.connect(port).await,
        }
    }
}

#[derive(Default)]
pub(crate) struct Backends {
    endpoints: Vec<Endpoint>,
}

impl Backends {
    pub(crate) fn create(endpoints: Vec<Endpoint>) -> Result<Self> {
        if endpoints.len() > MAX_ROUTED_ATTEMPTS {
            return Err(Error::invalid("too many ready routing targets"));
        }

        let mut attempts = BTreeSet::new();
        for endpoint in &endpoints {
            if !attempts.insert(endpoint.attempt) {
                return Err(Error::invalid("duplicate VM attempt in routing targets"));
            }

            PublishedPort::validate_all(&endpoint.ports)?;
        }
        Ok(Self { endpoints })
    }

    pub(crate) fn has_remote(&self) -> bool {
        self.endpoints
            .iter()
            .any(|endpoint| matches!(endpoint.upstream, Upstream::Remote(_)))
    }

    // Round-robin over the endpoints that publish `binding`, advancing `cursor`.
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

#[derive(Clone, Default)]
pub(crate) struct Routing(Arc<RwLock<Backends>>);

impl Routing {
    pub(crate) fn create(backends: Backends) -> Self {
        Self(Arc::new(RwLock::new(backends)))
    }

    pub(crate) fn replace(&self, backends: Backends) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = backends;
    }

    pub(crate) fn clear(&self) {
        self.replace(Backends::default());
    }

    pub(crate) fn read(&self) -> RwLockReadGuard<'_, Backends> {
        self.0.read().unwrap_or_else(PoisonError::into_inner)
    }
}

// Open connections per attempt, so a route writer can wait for a withdrawn
// attempt to drain.
#[derive(Clone, Default)]
pub(crate) struct Connections(Arc<Mutex<BTreeMap<AttemptId, u32>>>);

impl Connections {
    pub(crate) fn open(&self, attempt: AttemptId) -> ConnectionCount {
        *lock(&self.0).entry(attempt).or_default() += 1;
        ConnectionCount {
            connections: self.clone(),
            attempt,
        }
    }

    pub(crate) fn snapshot(&self) -> BTreeMap<AttemptId, u32> {
        lock(&self.0).clone()
    }
}

pub(crate) struct ConnectionCount {
    connections: Connections,
    attempt: AttemptId,
}

impl Drop for ConnectionCount {
    fn drop(&mut self) {
        let mut counts = lock(&self.connections.0);
        if let Some(count) = counts.get_mut(&self.attempt) {
            *count -= 1;
            if *count == 0 {
                counts.remove(&self.attempt);
            }
        }
    }
}
