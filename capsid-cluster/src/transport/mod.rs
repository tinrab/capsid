mod control;
mod listener;
mod routes;
mod service;

use std::{
    error::Error as StdError,
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::Duration,
};

use capsid_client::Attachment;
use capsid_identity::{ControlTransport, Identity, Info};
use capsid_model::{Category, cluster::Endpoint};
use capsid_authority::Authority;
use capsid_placement::node::NodeAddress;
pub use service::Service;
use tokio::sync::Semaphore;

use capsid_membership::{p2p, peers};
use capsid_attachment::Broker;
use capsid_controller::ExecutionHandle;
use capsid_cluster_protocol::{CREDENTIAL_VERSION, LEADER_HEADER, REQUEST_TIMEOUT};
use capsid_error::{Error, Result};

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

#[derive(Clone)]
struct Context {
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
