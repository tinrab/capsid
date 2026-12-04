use std::path::Path;

use capsid_model::cluster::{Role, WorkerSession};
use serde::{Deserialize, Serialize};

use capsid_membership::load_membership;
use super::transport;
use capsid_cluster_protocol::Route;
use crate::guest::{GuestCall, GuestReply};
use capsid_error::Result;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GuestCallRequest {
    pub(crate) session: WorkerSession,
    pub(crate) call: GuestCall,
}

pub(crate) async fn call(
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
