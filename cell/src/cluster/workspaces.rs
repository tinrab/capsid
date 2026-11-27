use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use cell_client::Attachment;
use cell_model::cluster::{Role, WorkerSession};
use cell_store::node::Capability;
use serde::{Deserialize, Serialize};
use tokio_rustls::TlsConnector;

use super::{
    dispatch::Worker,
    membership::load_membership,
    transport::{self, Route},
};
use crate::{
    error::{Error, Result},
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
    Ok(data::select(
        root,
        store,
        request.source,
        Some(request.session.node),
    )?)
}

pub(crate) fn connector(root: PathBuf) -> Connector {
    Arc::new(move |session, source| {
        let root = root.clone();
        Box::pin(async move { Ok(connect(&root, session, source).await?) })
    })
}

async fn connect(root: &Path, session: WorkerSession, source: Source) -> Result<Attachment> {
    let member = load_membership(root, Role::Worker)?;
    let config = Arc::new(cell_identity::client(
        &member.cluster,
        Some(member.credentials()),
    )?);
    // Only the leader serves workspace data; try each controller in turn.
    let info = &member.cluster;
    transport::any_controller(info, |target| {
        let config = Arc::clone(&config);
        async move {
            let route = Route::WorkspaceData;
            let stream = transport::connect(root, info, target, route.traffic()).await?;
            let name = rustls::pki_types::ServerName::IpAddress(target.address().ip().into());
            let tls = TlsConnector::from(config).connect(name, stream).await?;
            Ok(
                data::http_open(tls, route.path(), &WorkspaceDataRequest { session, source })
                    .await?,
            )
        }
    })
    .await
}
