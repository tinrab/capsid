use std::sync::Arc;

use capsid_error::Result;
use capsid_host::net;
use capsid_workspace_host::data;

use crate::{
    dispatch::WorkspaceDataCheck,
    transport::routes::{Received, Reply, submit},
    workspaces::WorkspaceDataRequest,
};

pub(crate) async fn open(received: Received<'_>) -> Result<Reply> {
    let connection = received.connection.clone();
    let (peer, input, upgrade) = received
        .admit_upgrade::<WorkspaceDataRequest>(data::PROTOCOL)
        .await?;
    let (source, node) = (input.source, input.session.node);
    let permit = connection.attachments.data_permit(source.grant)?;
    let plan = submit(&connection, peer.clone(), input).await?;
    let broker = Arc::clone(&connection.attachments);
    let backend = data::backend(plan, Arc::clone(&broker)).await?;
    data::relay(&broker, upgrade, backend, permit, move || {
        let check = WorkspaceDataCheck {
            peer: peer.clone(),
            source,
            node,
        };
        let connection = connection.clone();
        async move { connection.call(check).await }
    });
    Ok(net::switching_protocols(data::PROTOCOL))
}
