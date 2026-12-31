mod control;
mod hello;
mod in_process;
mod listener;
mod routes;
mod service;

use std::{
    collections::HashSet,
    num::NonZeroU64,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use capsid_attachment::Broker;
use capsid_authority::{Authority, Leadership};
use capsid_cluster_protocol::Route;
use capsid_cluster_registry::Registry;
use capsid_controller::{ExecutionHandle, Request};
use capsid_core::{Places, sync::lock};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, net, secret::Keyring};
use capsid_identity::{Identity, PeerDigest};
use capsid_model::time::UnixMillis;
use tokio::{sync::Semaphore, task};

use crate::{
    dispatch::Subject,
    egress_authority,
    project_api::{ProjectApi, Slot},
};

pub use crate::transport::{
    in_process::{InProcess, OpenPort},
    service::Service,
};

const MAX_OPERATIONS: u16 = 32;

// Chunks of images, bundles, checkpoints, and volumes read or written at once.
const MAX_TRANSFERS: usize = 16;

const MAX_LATE_RENEWALS: usize = 4;

#[derive(Clone)]
pub(crate) struct Operations {
    general: Arc<Semaphore>,

    transfers: Arc<Semaphore>,

    egress: Arc<Semaphore>,

    // Anybody who reaches a controller may ask for one of these.
    late_renewals: Arc<Semaphore>,
}

impl Default for Operations {
    fn default() -> Self {
        Self {
            general: Arc::new(Semaphore::new(usize::from(MAX_OPERATIONS))),
            transfers: Arc::new(Semaphore::new(MAX_TRANSFERS)),
            egress: Arc::new(Semaphore::new(egress_authority::MAX_CALLS)),
            late_renewals: Arc::new(Semaphore::new(MAX_LATE_RENEWALS)),
        }
    }
}

impl Operations {
    pub(crate) async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let permit = net::admit(&self.general, "cluster control operation")?;
        task::spawn_blocking(move || {
            let _permit = permit;
            operation()
        })
        .await?
    }

    // Reads or writes a chunk of a file. A transfer waits for its turn, and
    // the request's deadline bounds the wait.
    async fn transfer<T: Send + 'static>(
        &self,
        operation: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let permit = Arc::clone(&self.transfers)
            .acquire_owned()
            .await
            .map_err(|error| Error::internal("cluster transfers are closed").with_source(error))?;
        task::spawn_blocking(move || {
            let _permit = permit;
            operation()
        })
        .await?
    }

    async fn drain(&self) {
        let _guard = Arc::clone(&self.general)
            .acquire_many_owned(u32::from(MAX_OPERATIONS))
            .await;
    }
}

// Whether this controller serves nodes now, and under which epoch.
struct Lead {
    leadership: Leadership,

    leading: AtomicBool,

    epoch: AtomicU64,
}

impl Lead {
    fn leading(&self) -> bool {
        self.leading.load(Ordering::Acquire)
    }

    fn epoch(&self) -> NonZeroU64 {
        NonZeroU64::new(self.epoch.load(Ordering::Acquire)).unwrap_or(NonZeroU64::MIN)
    }
}

// What one request on a cluster connection is served with: shared state, what
// the listener knows about the peer, and who led when the request arrived.
#[derive(Clone)]
struct Connection {
    lead: Arc<Lead>,

    // Files that an upload is writing to.
    uploads: Arc<Mutex<HashSet<Subject>>>,

    // Open connections of each certificate.
    clients: Places<PeerDigest>,

    // Set on a connection that only gets this answer.
    refusal: Option<&'static str>,

    root: Arc<StateRoot>,

    authority: Authority,

    identity: Arc<Identity>,

    operations: Operations,

    epoch: NonZeroU64,

    execution: Arc<OnceLock<ExecutionHandle>>,

    api: Slot,

    attachments: Arc<Broker>,

    keyring: Keyring,

    transport_peer: Option<control::Peer>,

    transport_protocol: Option<&'static str>,

    certificate: Option<Arc<Vec<u8>>>,

    // Whether the registry was seen to have the certificate.
    taken_in: Arc<AtomicBool>,

    leading: bool,

    leader: Option<String>,
}

impl Connection {
    // A connection outlives a change of leader, so each request looks again.
    fn current(&self) -> Self {
        let mut connection = self.clone();
        connection.leading = self.lead.leading();
        connection.leader = self.lead.leadership.leader_address();
        connection.epoch = self.lead.epoch();
        connection
    }

    async fn registry<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Registry) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (authority, identity) = (self.authority.clone(), Arc::clone(&self.identity));
        self.operations
            .run(move || operation(&mut Registry::open(&authority, identity)?))
            .await
    }

    fn api(&self) -> Result<Arc<dyn ProjectApi>> {
        lock(&self.api)
            .clone()
            .ok_or_else(|| Error::busy("the project API is not serving"))
    }

    fn owner(&self) -> Result<&ExecutionHandle> {
        self.execution
            .get()
            .ok_or_else(|| Error::busy("controller execution owner is unavailable"))
    }

    async fn call<R: Request>(&self, request: R) -> Result<R::Reply> {
        self.owner()?.call(request).await
    }

    // Lets the registry have the certificate that the TLS handshake accepted,
    // once for each connection.
    async fn take_in(&self) -> Result<()> {
        if self.taken_in.load(Ordering::Acquire) {
            return Ok(());
        }

        if let Some(certificate) = self.certificate.clone() {
            self.registry(move |registry| registry.take_in(&certificate, UnixMillis::now()))
                .await?;
            self.taken_in.store(true, Ordering::Release);
        }
        Ok(())
    }

    // Requires the worker's client certificate and, on a peer transport, the
    // binding between that certificate and the Noise peer.
    async fn admit(&self, route: Route, peer: Option<PeerDigest>) -> Result<PeerDigest> {
        let peer = require_peer(peer)?;
        self.take_in().await?;
        if let Some(transport) = &self.transport_peer
            && !route.binds_peer()
        {
            let (certificate, transport_peer) = (peer.clone(), transport.id);
            let binding = self
                .registry(move |registry| {
                    registry.authorize_peer(transport_peer, &certificate, UnixMillis::now())
                })
                .await?;
            transport.arm(binding);
        }
        Ok(peer)
    }
}

fn require_peer(peer: Option<PeerDigest>) -> Result<PeerDigest> {
    peer.ok_or_else(|| Error::denied("worker client certificate is required"))
}
