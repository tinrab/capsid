use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
    pin::Pin,
    sync::{Arc, Mutex, RwLock, RwLockReadGuard},
};

use capsid_client::Attachment;
use capsid_core::{
    len_u64,
    sync::{lock, read, write},
};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, NodeId, PublishedPort, RevisionId, WorkloadId,
    publication::{self, Admission, MAX_ROUTED_ATTEMPTS, PublicationTarget, Split},
};
use capsid_protocol::forwarding::{MAX_CONNECTIONS, Request};
use capsid_runtime::Channel;
use tokio::{net::UnixStream, task};

// One ready attempt that published connections may be routed to.
#[derive(Clone)]
pub struct Endpoint {
    pub upstream: Upstream,

    pub attempt: AttemptId,

    pub revision: Option<RevisionId>,

    pub ports: Vec<PublishedPort>,
}

pub type Connecting<'a> = Pin<Box<dyn Future<Output = Result<Attachment>> + Send + 'a>>;

// A route to a published port through the worker that runs the attempt.
pub trait WorkerUpstream: Send + Sync {
    fn connect(&self, port: NonZeroU16) -> Connecting<'_>;
}

// Opens routes to attempts through their workers; the cluster implements it, so
// the publication data plane does not depend on the cluster.
pub trait WorkerConnector {
    fn open(
        &self,
        root: &StateRoot,
        workload: WorkloadId,
        target: &PublicationTarget,
        node: NodeId,
    ) -> Result<Arc<dyn WorkerUpstream>>;
}

#[derive(Clone)]
pub enum Upstream {
    // A supervisor publishes its own guest's ports over the guest's channel.
    Guest(Channel),
    Worker(Arc<dyn WorkerUpstream>),
}

impl Endpoint {
    pub async fn connect(&self, port: NonZeroU16) -> Result<Attachment> {
        match &self.upstream {
            Upstream::Guest(channel) => {
                let (channel, request) = (channel.clone(), Request::new(self.attempt, port));
                let guest = task::spawn_blocking(move || channel.forward(&request)).await??;
                Ok(Box::new(UnixStream::from_std(guest)?))
            }
            Upstream::Worker(worker) => worker.connect(port).await,
        }
    }
}

#[derive(Default)]
pub struct Backends {
    endpoints: Vec<Endpoint>,

    split: Option<Split>,
}

impl Backends {
    pub fn create(endpoints: Vec<Endpoint>, split: Option<Split>) -> Result<Self> {
        if endpoints.len() > MAX_ROUTED_ATTEMPTS {
            return Err(Error::invalid("too many ready routing targets"));
        }

        if split.is_some_and(|split| !split.valid()) {
            return Err(Error::invalid("invalid traffic split"));
        }

        let mut attempts = BTreeSet::new();
        for endpoint in &endpoints {
            if !attempts.insert(endpoint.attempt) {
                return Err(Error::invalid("duplicate VM attempt in routing targets"));
            }

            PublishedPort::validate_all(&endpoint.ports)?;
        }
        Ok(Self { endpoints, split })
    }

    // The endpoints that publish `binding`, in the order this pick tries
    // them, advancing `cursor`: round robin, weighted by the split.
    pub(crate) fn candidates(
        &self,
        binding: &PublishedPort,
        cursor: &mut usize,
    ) -> Vec<(&Endpoint, NonZeroU16)> {
        let routed: Vec<_> = self
            .endpoints
            .iter()
            .filter_map(|endpoint| {
                let port = endpoint
                    .ports
                    .iter()
                    .find(|port| port.same_binding(binding))?;
                Some((endpoint, port.guest_port))
            })
            .collect();
        if routed.is_empty() {
            return routed;
        }

        let turn = *cursor;
        *cursor = cursor.wrapping_add(1);
        publication::ordered(
            routed,
            turn,
            self.split.map(|split| split.percent),
            |(endpoint, _)| {
                self.split
                    .is_some_and(|split| endpoint.revision == Some(split.revision))
            },
        )
    }
}

#[derive(Clone, Default)]
pub struct Routing(Arc<RwLock<Backends>>);

impl Routing {
    pub fn new(backends: Backends) -> Self {
        Self(Arc::new(RwLock::new(backends)))
    }

    pub fn replace(&self, backends: Backends) {
        *write(&self.0) = backends;
    }

    pub fn clear(&self) {
        self.replace(Backends::default());
    }

    pub(crate) fn read(&self) -> RwLockReadGuard<'_, Backends> {
        read(&self.0)
    }
}

// Open connections per attempt, so a route writer can wait for a withdrawn
// attempt to drain, and those that wait for one.
#[derive(Clone, Default)]
pub(crate) struct Connections(Arc<Mutex<Counted>>);

#[derive(Default)]
struct Counted {
    admission: Admission,

    waiting: u32,

    active: BTreeMap<AttemptId, u32>,
}

impl Connections {
    pub(crate) fn admit(&self, admission: &Admission) {
        lock(&self.0).admission.clone_from(admission);
    }

    // Whether a connection that waits may go on waiting.
    pub(crate) fn holding(&self) -> bool {
        let counted = lock(&self.0);
        counted.admission.hold && !counted.admission.full
    }

    pub(crate) fn wait(&self, most: u32) -> Option<Waiting> {
        let mut counted = lock(&self.0);
        if !counted.admission.hold || counted.admission.full || counted.waiting >= most {
            return None;
        }

        counted.waiting += 1;
        Some(Waiting(self.clone()))
    }

    // Counts a connection to an attempt, unless it has as many as it takes.
    pub(crate) fn open(&self, attempt: AttemptId) -> Option<ConnectionCount> {
        let mut counted = lock(&self.0);
        let count = counted.active.entry(attempt).or_default();
        if len_u64(MAX_CONNECTIONS) <= u64::from(*count) {
            return None;
        }

        *count += 1;
        Some(ConnectionCount {
            connections: self.clone(),
            attempt,
        })
    }

    pub(crate) fn snapshot(&self) -> (u32, BTreeMap<AttemptId, u32>) {
        let counted = lock(&self.0);
        (counted.waiting, counted.active.clone())
    }
}

pub(crate) struct Waiting(Connections);

impl Drop for Waiting {
    fn drop(&mut self) {
        lock(&self.0.0).waiting -= 1;
    }
}

pub(crate) struct ConnectionCount {
    connections: Connections,

    attempt: AttemptId,
}

impl Drop for ConnectionCount {
    fn drop(&mut self) {
        let active = &mut lock(&self.connections.0).active;
        if let Some(count) = active.get_mut(&self.attempt) {
            *count -= 1;
            if *count == 0 {
                active.remove(&self.attempt);
            }
        }
    }
}
