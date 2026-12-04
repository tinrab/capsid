use std::path::Path;

use capsid_model::cluster::{Role, WorkerSession};
use serde::{Deserialize, Serialize};

use super::{membership::load_membership, transport};
use crate::{
    cluster::transport::Route,
    error::Result,
    guest::{GuestCall, GuestReply},
};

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
    transport::request(
        root,
        &member.cluster,
        Some(member.credentials()),
        Route::Guest,
        &GuestCallRequest { session, call },
    )
    .await
}
