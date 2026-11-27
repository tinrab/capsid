use std::path::Path;

use serde::{Deserialize, Serialize};

use super::{membership::load_membership, sessions::Session, transport};
use crate::{
    cluster::transport::Route,
    error::Result,
    guest::{GuestCall, GuestReply},
};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GuestCallRequest {
    pub session: Session,
    pub call: GuestCall,
}

pub(crate) async fn call(root: &Path, session: Session, call: GuestCall) -> Result<GuestReply> {
    let member = load_membership(root)?;
    transport::request(
        &member.cluster,
        Some(member.credentials()),
        Route::Guest,
        &GuestCallRequest { session, call },
    )
    .await
}
