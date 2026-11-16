use std::{num::NonZeroU64, path::Path, sync::Arc};

use serde::{Deserialize, Serialize};
use tokio_rustls::TlsConnector;

use super::{
    membership::load_membership,
    pki,
    registry::Registry,
    sessions::Session,
    transport::{self, Route},
};
use crate::{
    client::Attachment,
    domain::NodeId,
    error::{Error, Result},
    node::Capability,
    store::ControllerStore,
    workspace::data::{self, Source},
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub(crate) session: Session,
    pub(crate) source: Source,
}

pub(crate) fn execute(
    root: &Path,
    store: &ControllerStore,
    registry: &mut Registry<'_>,
    peer: &str,
    epoch: NonZeroU64,
    request: Request,
) -> Result<(Vec<u8>, Source, NodeId)> {
    registry.with_execution(peer, request.session, epoch, |report| {
        if !report.has(Capability::WorkspaceData) {
            return Err(Error::denied(
                "source worker has no workspace data capability",
            ));
        }
        Ok(())
    })?;
    let plan = data::select(root, store, request.source, Some(request.session.node))?;
    Ok((
        serde_json::to_vec(&plan)?,
        request.source,
        request.session.node,
    ))
}

pub(crate) async fn connect(root: &Path, session: Session, source: Source) -> Result<Attachment> {
    let member = load_membership(root)?;
    let config = Arc::new(pki::client(&member.cluster, Some(member.credentials()))?);
    // Only the leader serves workspace data; try each controller in turn.
    let mut last = None;
    for target in &member.cluster.controllers {
        let opened = async {
            let route = Route::WorkspaceData;
            let stream = transport::connect(&member.cluster, *target, route.traffic()).await?;
            let name = rustls::pki_types::ServerName::IpAddress(target.0.ip().into());
            let tls = TlsConnector::from(Arc::clone(&config))
                .connect(name, stream)
                .await?;
            Ok::<_, Error>(data::http_open(tls, route.path(), &Request { session, source }).await?)
        };
        match opened.await {
            Ok(stream) => return Ok(stream),
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap_or_else(|| Error::busy("no controller is known")))
}
