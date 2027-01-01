use std::sync::Arc;

use capsid_attachment::workspace::Source;
use capsid_client::Attachment;
use capsid_cluster_protocol::Route;
use capsid_cluster_registry::Worker;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_membership::{MemberLink, load_membership};
use capsid_model::cluster::{Role, WorkerSession};
use capsid_placement::node::Capability;
use capsid_workspace_host::{data, gateway::Connector};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::polling::current_session;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceDataRequest {
    pub session: WorkerSession,

    pub source: Source,
}

pub(crate) fn execute(worker: Worker<'_>, request: WorkspaceDataRequest) -> Result<data::Plan> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
    } = worker;
    registry.with_execution(peer, request.session, epoch, now, |report| {
        if !report.has(Capability::WorkspaceData) {
            return Err(Error::denied(
                "source worker has no workspace data capability",
            ));
        }
        Ok(())
    })?;
    // Outside the transaction above, since it opens the registry again.
    data::select(root, store, request.source, request.session.node)
}

pub(crate) fn connector(
    root: StateRoot,
    link: MemberLink,
    session: watch::Receiver<Option<WorkerSession>>,
) -> Connector {
    Arc::new(move |source| {
        let (root, link, session) = (root.clone(), link.clone(), current_session(&session));
        Box::pin(async move { connect(&root, &link, session?, source).await })
    })
}

// Only the leader serves workspace data.
async fn connect(
    root: &StateRoot,
    link: &MemberLink,
    session: WorkerSession,
    source: Source,
) -> Result<Attachment> {
    let member = load_membership(root, Role::Worker)?;
    let request = WorkspaceDataRequest { session, source };
    let stream = link
        .upgrade(&member, Route::WorkspaceData, data::PROTOCOL, &request)
        .await?;
    Ok(Box::new(stream))
}
