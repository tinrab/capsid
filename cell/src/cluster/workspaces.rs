use std::{
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::Arc,
};

use cell_model::NodeId;
use serde::{Deserialize, Serialize};
use tokio_rustls::TlsConnector;
use cell_model::cluster::WorkerSession;

use super::{
    membership::load_membership,
    pki,
    registry::Registry,
    transport::{self, Route},
};
use crate::{
    cluster::PeerDigest,
    error::{Error, Result},
    net::Attachment,
    node::Capability,
    store::ControllerStore,
    workspace::{
        data::{self, Source},
        gateway::Connector,
    },
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceDataRequest {
    pub(crate) session: WorkerSession,
    pub(crate) source: Source,
}

pub(crate) fn execute(
    root: &Path,
    store: &ControllerStore,
    registry: &mut Registry<'_>,
    peer: &PeerDigest,
    epoch: NonZeroU64,
    request: WorkspaceDataRequest,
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

pub(crate) fn connector(root: PathBuf) -> Connector {
    Arc::new(move |session, source| {
        let root = root.clone();
        Box::pin(async move { Ok(connect(&root, session, source).await?) })
    })
}

async fn connect(root: &Path, session: WorkerSession, source: Source) -> Result<Attachment> {
    let member = load_membership(root)?;
    let config = Arc::new(pki::client(&member.cluster, Some(member.credentials()))?);
    // Only the leader serves workspace data; try each controller in turn.
    let info = &member.cluster;
    transport::any_controller(info, |target| {
        let config = Arc::clone(&config);
        async move {
            let route = Route::WorkspaceData;
            let stream = transport::connect(info, target, route.traffic()).await?;
            let name = rustls::pki_types::ServerName::IpAddress(target.0.ip().into());
            let tls = TlsConnector::from(config).connect(name, stream).await?;
            Ok(data::http_open(tls, route.path(), &WorkspaceDataRequest { session, source }).await?)
        }
    })
    .await
}
