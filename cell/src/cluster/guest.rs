use std::{io, path::Path};

use axum::http::Method;
use serde::{Deserialize, Serialize};

use super::{sessions::Session, transport, worker::load_membership};
use crate::guest::{GuestCall, GuestReply};

pub(crate) const PATH: &str = "/worker/v1/guest";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub session: Session,
    pub call: GuestCall,
}

pub(crate) async fn call(root: &Path, session: Session, call: GuestCall) -> io::Result<GuestReply> {
    let member = load_membership(root)?;
    transport::request(
        &member.cluster,
        Some((&member.certificate.certificate, &member.key)),
        Method::POST,
        PATH,
        &Request { session, call },
    )
    .await
}
