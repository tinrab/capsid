//! Relay guest ledger operations from an enrolled worker to the controller.

use std::{io, path::Path};

use axum::http::Method;
use serde::{Deserialize, Serialize};

use super::{sessions::Session, transport, worker::load_membership};
use crate::ledger::{GuestReply, GuestRequest};

pub(super) const PATH: &str = "/worker/v1/ledger";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    pub session: Session,
    pub guest: GuestRequest,
}

/// Send one guest operation over the bulk path, so ledger traffic cannot
/// starve heartbeats or lifecycle control.
pub(crate) async fn call(
    root: &Path,
    session: Session,
    guest: GuestRequest,
) -> io::Result<GuestReply> {
    let member = load_membership(root)?;
    transport::request(
        &member.cluster,
        Some((&member.certificate.certificate, &member.key)),
        Method::POST,
        PATH,
        &Request { session, guest },
    )
    .await
}
