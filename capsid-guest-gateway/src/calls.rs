use capsid_cluster_protocol::{Call, Route};
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_membership::load_membership;
use capsid_model::cluster::{Role, WorkerSession};
use serde::{Deserialize, Serialize};

use crate::{GuestCall, GuestReply};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestCallRequest {
    pub session: WorkerSession,
    pub call: GuestCall,
}

impl Call for GuestCallRequest {
    type Reply = GuestReply;

    fn route(&self) -> Route {
        Route::Guest
    }
}

pub async fn call(root: &StateRoot, session: WorkerSession, call: GuestCall) -> Result<GuestReply> {
    let member = load_membership(root, Role::Worker)?;
    capsid_cluster_protocol::call(
        root,
        &member.cluster,
        Some(member.credentials()),
        &GuestCallRequest { session, call },
    )
    .await
}
