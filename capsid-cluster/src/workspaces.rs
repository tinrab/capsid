use std::sync::Arc;

use capsid_attachment::workspace::Source;
use capsid_client::Attachment;
use capsid_cluster_protocol::{Route, any_controller, connect_tls};
use capsid_cluster_registry::Worker;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_membership::load_membership;
use capsid_model::cluster::{Role, WorkerSession};
use capsid_placement::node::Capability;
use capsid_workspace_host::{data, gateway::Connector};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceDataRequest {
    pub session: WorkerSession,
    pub source: Source,
}

pub fn execute(worker: Worker<'_>, request: WorkspaceDataRequest) -> Result<data::Plan> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    registry.with_execution(peer, request.session, epoch, now, |report| {
        if !report.has(Capability::WorkspaceData) {
            return Err(Error::denied(
                "source worker has no workspace data capability",
            ));
        }
        Ok(())
    })?;
    data::select(root, store, request.source, request.session.node)
}

pub fn connector(root: StateRoot) -> Connector {
    Arc::new(move |session, source| {
        let root = root.clone();
        Box::pin(async move { connect(&root, session, source).await })
    })
}

async fn connect(root: &StateRoot, session: WorkerSession, source: Source) -> Result<Attachment> {
    let member = load_membership(root, Role::Worker)?;
    // Only the leader serves workspace data; try each controller in turn.
    let (info, credentials) = (&member.cluster, member.credentials());
    any_controller(root, info, |target| async move {
        let route = Route::WorkspaceData;
        let tls = connect_tls(root, info, target, route.traffic(), Some(credentials), &[]).await?;
        data::http_open(tls, route.path(), &WorkspaceDataRequest { session, source }).await
    })
    .await
}
