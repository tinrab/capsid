use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_cluster_protocol::Route;
use capsid_core::sync;
use capsid_egress::lease::Question;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_membership::{MemberLink, load_membership};
use capsid_model::{
    PendingReason,
    cluster::{Role, WorkerSession},
    versions,
};
use serde::{Deserialize, Serialize};
use tokio::time;
use zeroize::Zeroizing;

const FORWARD_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorityRequest {
    pub version: u32,

    pub session: WorkerSession,

    pub question: Question,
}

// The way from the helpers of this worker's attempts to the leader.
#[derive(Clone)]
pub struct Source {
    root: StateRoot,

    link: MemberLink,

    session: Arc<Mutex<Option<WorkerSession>>>,
}

fn unavailable() -> Error {
    PendingReason::AuthorityUnavailable.into()
}

impl Source {
    pub(crate) fn new(root: StateRoot, link: MemberLink) -> Self {
        Self {
            root,
            link,
            session: Arc::default(),
        }
    }

    pub fn socket(&self) -> PathBuf {
        self.root.egress_socket()
    }

    pub fn update(&self, session: Option<WorkerSession>) {
        *sync::lock(&self.session) = session;
    }

    pub(crate) async fn forward(&self, question: Question) -> Result<Zeroizing<Vec<u8>>> {
        let session = (*sync::lock(&self.session)).ok_or_else(unavailable)?;
        let membership = load_membership(&self.root, Role::Worker)?;
        let request = AuthorityRequest {
            version: versions::CLUSTER_PROTOCOL,
            session,
            question,
        };
        let forwarding = self
            .link
            .request_bytes(&membership, Route::Egress, &request);
        time::timeout(FORWARD_TIMEOUT, forwarding)
            .await
            .map_err(|error| unavailable().with_source(error))?
            .map(Zeroizing::new)
    }
}
