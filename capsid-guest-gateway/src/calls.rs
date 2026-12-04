use std::path::Path;

use capsid_model::cluster::{Role, WorkerSession};
use serde::{Deserialize, Serialize};

use capsid_membership::load_membership;
use capsid_cluster_protocol::Route;
use crate::{GuestCall, GuestReply};
use capsid_error::Result;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestCallRequest {
    pub session: WorkerSession,
    pub call: GuestCall,
}

pub async fn call(
    root: &Path,
    session: WorkerSession,
    call: GuestCall,
) -> Result<GuestReply> {
    let member = load_membership(root, Role::Worker)?;
    capsid_cluster_protocol::request(
        root,
        &member.cluster,
        Some(member.credentials()),
        Route::Guest,
        &GuestCallRequest { session, call },
    )
    .await
}
