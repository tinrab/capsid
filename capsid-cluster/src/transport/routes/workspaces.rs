use std::sync::Arc;

use capsid_cluster_protocol::Route;
use capsid_error::Result;
use capsid_host::net;
use capsid_identity::PeerDigest;
use capsid_workspace_host::data;
use http_body_util::Full;
use hyper::{
    body::{Bytes, Incoming},
    http::{Request, Response},
    upgrade,
};

use crate::{
    dispatch::WorkspaceDataCheck,
    transport::{
        Connection,
        routes::{body, parse, submit},
    },
    workspaces::WorkspaceDataRequest,
};

pub(crate) async fn open(
    mut request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: Connection,
) -> Result<Response<Full<Bytes>>> {
    let route = Route::WorkspaceData;
    let peer = connection.admit(route, peer).await?;
    data::require_upgrade(request.headers())?;
    let upgrade = upgrade::on(&mut request);
    let input: WorkspaceDataRequest = parse(
        &body(request, route).await?,
        "invalid workspace data request",
    )?;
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
