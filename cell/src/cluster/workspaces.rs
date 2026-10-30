//! Worker mTLS authenticates the source; the controller selects storage authority.

use std::{io, num::NonZeroU64, path::Path, sync::Arc};

use serde::{Deserialize, Serialize};
use tokio_rustls::TlsConnector;

use super::{registry::Registry, sessions::Session, worker::load_membership};
use crate::{
    client::Attachment,
    domain::NodeId,
    node::Capability,
    store::ControllerStore,
    workspace::data::{self, Source},
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    pub(super) session: Session,
    pub(super) source: Source,
}

pub(super) fn execute(
    root: &Path,
    store: &ControllerStore,
    registry: &mut Registry<'_>,
    peer: &str,
    epoch: NonZeroU64,
    body: &[u8],
) -> io::Result<(Vec<u8>, Source, NodeId)> {
    let request: Request = serde_json::from_slice(body).map_err(io::Error::other)?;
    registry.with_execution(peer, request.session, epoch, |report| {
        if !report.has(Capability::WorkspaceData) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "source worker has no workspace data capability",
            ));
        }
        Ok(())
    })?;
    let plan = data::select(root, store, request.source, Some(request.session.node))?;
    Ok((
        serde_json::to_vec(&plan).map_err(io::Error::other)?,
        request.source,
        request.session.node,
    ))
}

pub(crate) async fn connect(
    root: &Path,
    session: Session,
    source: Source,
) -> io::Result<Attachment> {
    let member = load_membership(root)?;
    let config = Arc::new(super::pki::client(
        &member.cluster,
        Some((&member.certificate.certificate, &member.key)),
    )?);
    // Only the leader serves workspace data; try each controller in turn.
    let mut last = None;
    for target in &member.cluster.controllers {
        let opened = async {
            let stream = super::transport::connect_bulk(&member.cluster, *target).await?;
            let name = rustls::pki_types::ServerName::IpAddress(target.0.ip().into());
            let tls = TlsConnector::from(Arc::clone(&config))
                .connect(name, stream)
                .await?;
            data::http_open(
                tls,
                "/worker/v1/workspace-data",
                &Request { session, source },
            )
            .await
        };
        match opened.await {
            Ok(stream) => return Ok(stream),
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap_or_else(|| io::Error::other("no controller is known")))
}
