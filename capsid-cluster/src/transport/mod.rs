mod control;
mod listener;
mod routes;
mod service;

use std::{
    num::NonZeroU64,
    path::PathBuf,
    sync::{Arc, OnceLock},
};

use capsid_attachment::Broker;
use capsid_authority::Authority;
use capsid_cluster_protocol::Route;
use capsid_cluster_registry::Registry;
use capsid_controller::{ExecutionHandle, Request};
use capsid_error::{Error, Result};
use capsid_identity::{Identity, PeerDigest};
use capsid_model::time::UnixMillis;
use tokio::sync::Semaphore;

pub use crate::transport::service::Service;

const MAX_OPERATIONS: u32 = 32;

const MAX_EGRESS_OPERATIONS: usize = 8;

#[derive(Clone)]
struct Operations {
    general: Arc<Semaphore>,
    egress: Arc<Semaphore>,
}

impl Default for Operations {
    fn default() -> Self {
        Self {
            general: Arc::new(Semaphore::new(MAX_OPERATIONS as usize)),
            egress: Arc::new(Semaphore::new(MAX_EGRESS_OPERATIONS)),
        }
    }
}

impl Operations {
    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let permit = Arc::clone(&self.general)
            .try_acquire_owned()
            .map_err(|_| Error::busy("cluster control operations are at capacity"))?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            operation()
        })
        .await?
    }

    async fn drain(&self) {
        let _guard = Arc::clone(&self.general)
            .acquire_many_owned(MAX_OPERATIONS)
            .await;
    }
}

// What one accepted cluster connection serves with: shared state, and what
// the listener knew about leadership and the peer when it accepted it.
#[derive(Clone)]
struct Connection {
    root: Arc<PathBuf>,
    authority: Authority,
    identity: Arc<Identity>,
    operations: Operations,
    epoch: NonZeroU64,
    execution: Arc<OnceLock<ExecutionHandle>>,
    attachments: Arc<Broker>,
    transport_peer: Option<control::Peer>,
    transport_protocol: Option<&'static str>,
    certificate: Option<Arc<Vec<u8>>>,
    leading: bool,
    leader: Option<String>,
}

impl Connection {
    async fn registry<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Registry) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (authority, identity) = (self.authority.clone(), Arc::clone(&self.identity));
        self.operations
            .run(move || operation(&mut Registry::open(&authority, identity)?))
            .await
    }

    fn owner(&self) -> Result<&ExecutionHandle> {
        self.execution
            .get()
            .ok_or_else(|| Error::busy("controller execution owner is unavailable"))
    }

    async fn call<R: Request>(&self, request: R) -> Result<R::Reply> {
        self.owner()?.call(request).await
    }

    // Requires the worker's client certificate and, on a peer transport, the
    // binding between that certificate and the Noise peer.
    async fn admit(&self, route: Route, peer: Option<PeerDigest>) -> Result<PeerDigest> {
        let peer = require_peer(peer)?;
        if let Some(transport) = &self.transport_peer
            && !route.binds_peer()
        {
            let (certificate, transport_peer) = (peer.clone(), transport.id);
            let binding = self
                .registry(move |registry| {
                    registry.authorize_transport_peer(
                        transport_peer,
                        &certificate,
                        UnixMillis::now(),
                    )
                })
                .await
                .map_err(|_| Error::denied("management peer binding is not authorized"))?;
            transport.arm(binding);
        }
        Ok(peer)
    }
}

fn require_peer(peer: Option<PeerDigest>) -> Result<PeerDigest> {
    peer.ok_or_else(|| Error::denied("worker client certificate is required"))
}
