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
};
use hyper_util::rt::TokioIo;

use crate::{
    dispatch::WorkspaceDataCheck,
    transport::{
        Connection,
        routes::{CHECK_INTERVAL, UPGRADE_TIMEOUT, body, parse, submit, switching_protocols},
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
    let upgrade = hyper::upgrade::on(&mut request);
    let input: WorkspaceDataRequest = parse(
        &body(request, route).await?,
        "invalid workspace data request",
    )?;
    let (source, node) = (input.source, input.session.node);
    let permit = connection.attachments.data_permit(source.grant)?;
    let plan = submit(&connection, peer.clone(), input).await?;
    let mut backend = data::backend(plan, Arc::clone(&connection.attachments)).await?;
    let broker = Arc::clone(&connection.attachments);
    let tasks = broker.tasks.clone();
    tasks.spawn(async move {
        let _permit = permit;
        let Ok(Ok(upgraded)) = tokio::time::timeout(UPGRADE_TIMEOUT, upgrade).await else {
            return;
        };
        let mut wire = TokioIo::new(upgraded);
        let monitor = async {
            loop {
                let check = WorkspaceDataCheck {
                    peer: peer.clone(),
                    source,
                    node,
                };
                if connection.call(check).await.is_err() {
                    return;
                }

                tokio::time::sleep(CHECK_INTERVAL).await;
            }
        };
        // Source heartbeat loss does not cancel an already-authorized data
        // stream. Desired state, grant identity, and storage fencing still do.
        tokio::select! {
            () = broker.stopped() => {},
            () = monitor => {},
            _ = net::relay_until_eof(&mut wire, &mut backend) => {},
        }
    });
    switching_protocols(data::PROTOCOL)
}
