use std::{sync::Arc, time::Duration};

use capsid_cluster_protocol::HttpError;
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_identity::PeerDigest;
use capsid_workspace_host::data;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    http::{Request, Response, StatusCode},
};
use hyper_util::rt::TokioIo;

use super::{owner, parse};
use crate::{
    dispatch::{Call, Caller, Reply, WorkerRequest, WorkspaceDataCheck},
    transport::Context,
    workspaces,
};

const MAX_REQUEST_BYTES: usize = 4096;

const UPGRADE_TIMEOUT: Duration = Duration::from_secs(3);

const CHECK_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) async fn open(
    mut request: Request<Incoming>,
    peer: PeerDigest,
    context: Context,
) -> Result<Response<Full<Bytes>>> {
    data::require_upgrade(request.headers())?;
    let upgrade = hyper::upgrade::on(&mut request);
    let bytes = Limited::new(request.into_body(), MAX_REQUEST_BYTES)
        .collect()
        .await
        .map_err(HttpError::Body)?
        .to_bytes();
    let input: workspaces::WorkspaceDataRequest = parse(&bytes, "invalid workspace data request")?;
    let (source, node) = (input.source, input.session.node);
    let permit = context.attachments.data_permit(source.grant)?;
    let caller = Caller {
        peer: peer.clone(),
        epoch: context.epoch,
    };
    let plan = match owner(
        &context,
        WorkerRequest {
            caller,
            call: Call::WorkspaceData(input),
        },
    )
    .await?
    {
        Reply::Plan(plan) => plan,
        _ => {
            return Err(Error::internal(
                "workspace data call returned another reply",
            ));
        }
    };
    let mut backend = data::backend(plan, Arc::clone(&context.attachments)).await?;
    let broker = Arc::clone(&context.attachments);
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
                if owner(&context, check).await.is_err() {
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
    Ok(Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header("connection", "upgrade")
        .header("upgrade", data::PROTOCOL)
        .body(Full::new(Bytes::new()))
        .map_err(HttpError::from)?)
}
