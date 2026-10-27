//! Worker mTLS authenticates the source; the controller selects storage authority.

use std::io;
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use super::{registry::Registry, sessions::Session, worker::load_membership};
use crate::workspace::data::{self, Source};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    pub(super) session: Session,
    pub(super) source: Source,
}

pub(super) fn execute(
    root: &Path,
    store: &crate::store::ControllerStore,
    registry: &mut Registry<'_>,
    peer: &str,
    epoch: NonZeroU64,
    body: &[u8],
) -> io::Result<(Vec<u8>, Source, crate::domain::NodeId)> {
    let request: Request = serde_json::from_slice(body).map_err(io::Error::other)?;
    registry.with_execution(peer, request.session, epoch, |report| {
        if report.workspace_data_version != Some(data::VERSION) {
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
) -> io::Result<crate::client::Attachment> {
    let member = load_membership(root)?;
    let stream = TcpStream::connect(member.cluster.endpoint.0).await?;
    let name = rustls::pki_types::ServerName::IpAddress(member.cluster.endpoint.0.ip().into());
    let config = super::pki::client(
        &member.cluster,
        Some((&member.certificate.certificate, &member.key)),
    )?;
    let tls = TlsConnector::from(Arc::new(config))
        .connect(name, stream)
        .await?;
    data::http_open(
        tls,
        "/worker/v1/workspace-data",
        &Request { session, source },
    )
    .await
}
