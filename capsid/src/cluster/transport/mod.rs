mod client;
mod control;
mod listener;
mod route;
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
use capsid_store::{Authority, node::NodeAddress};
pub(crate) use client::{
    any_controller, attachment_connect, connect_worker, request, request_bytes,
};
pub(crate) use route::{Route, Traffic};
pub use service::Service;
use tokio::sync::Semaphore;

use super::{p2p, peers};
use crate::{
    attachment::Broker,
    controller::ExecutionHandle,
    error::{Error, Result},
};

pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) const LEADER_HEADER: &str = "x-capsid-leader";

const CREDENTIAL_VERSION: &str = "1";

const MAX_OPERATIONS: u32 = 32;

const MAX_EGRESS_OPERATIONS: usize = 8;

#[derive(Debug, thiserror::Error)]
pub(crate) enum HttpError {
    #[error("cluster HTTP")]
    Http(#[from] hyper::Error),

    #[error("cluster HTTP request")]
    Request(#[from] hyper::http::Error),

    #[error("cluster HTTP body: {0}")]
    Body(Box<dyn StdError + Send + Sync>),
}

impl From<HttpError> for Error {
    fn from(error: HttpError) -> Self {
        Self::new(Category::Internal, "cluster transport").with_source(error)
    }
}

pub(crate) async fn connect(
    root: &Path,
    info: &Info,
    target: Endpoint,
    traffic: Traffic,
) -> Result<Attachment> {
    let protocol = match traffic {
        Traffic::Control => peers::CONTROL_PROTOCOL,
        Traffic::Bulk => peers::BULK_PROTOCOL,
    };
    let peer = info.libp2p.map(|_| p2p::local_directory(root));
    p2p::connect_destination(
        peer.as_deref(),
        control_destination(info, target)?,
        protocol,
    )
    .await
}

pub(crate) fn control_destination(info: &Info, target: Endpoint) -> Result<NodeAddress> {
    info.validate()?;
    match info.control_transport {
        ControlTransport::Tcp => Ok(NodeAddress::Tcp {
            endpoint: target.into(),
        }),
        ControlTransport::Libp2p => Ok(NodeAddress::Libp2p {
            peer: info
                .libp2p
                .ok_or_else(|| Error::internal("controller PeerId is missing"))?,
        }),
    }
}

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
