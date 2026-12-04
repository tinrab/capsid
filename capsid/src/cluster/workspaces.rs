use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use capsid_client::Attachment;
use capsid_model::cluster::{Role, WorkerSession};
use capsid_store::node::Capability;
use serde::{Deserialize, Serialize};
use tokio_rustls::TlsConnector;

use capsid_cluster_registry::Worker;
use super::transport;
use capsid_membership::load_membership;
use capsid_cluster_protocol::Route;
use capsid_error::{Error, Result};
use capsid_workspace_host::{data, gateway::Connector};
use capsid_attachment::workspace::Source;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceDataRequest {
    pub(crate) session: WorkerSession,
    pub(crate) source: Source,
}

pub(crate) fn execute(worker: Worker<'_>, request: WorkspaceDataRequest) -> Result<data::Plan> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        ..
    } = worker;
    registry.with_execution(peer, request.session, epoch, |report| {
        if !report.has(Capability::WorkspaceData) {
            return Err(Error::denied(
                "source worker has no workspace data capability",
            ));
        }
        Ok(())
    })?;
    data::select(root, store, request.source, Some(request.session.node))
}

pub(crate) fn connector(root: PathBuf) -> Connector {
    Arc::new(move |session, source| {
        let root = root.clone();
        Box::pin(async move { connect(&root, session, source).await })
    })
}

async fn connect(root: &Path, session: WorkerSession, source: Source) -> Result<Attachment> {
    let member = load_membership(root, Role::Worker)?;
    let config = Arc::new(capsid_identity::client(
        &member.cluster,
        Some(member.credentials()),
    )?);
    // Only the leader serves workspace data; try each controller in turn.
    let info = &member.cluster;
    capsid_cluster_protocol::any_controller(info, |target| {
        let config = Arc::clone(&config);
        async move {
            let route = Route::WorkspaceData;
            let stream = capsid_cluster_protocol::connect(root, info, target, route.traffic()).await?;
            let name = rustls::pki_types::ServerName::IpAddress(target.address().ip().into());
            let tls = TlsConnector::from(config).connect(name, stream).await?;
            data::http_open(tls, route.path(), &WorkspaceDataRequest { session, source }).await
        }
    })
    .await
}
