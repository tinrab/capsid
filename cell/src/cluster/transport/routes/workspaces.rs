use std::{sync::Arc, time::Duration};

use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    http::{Request, Response, StatusCode},
};
use hyper_util::rt::TokioIo;

use super::{owner, parse, require_peer};
use crate::{
    cluster::{
        PeerDigest,
        dispatch::{self, Call, Caller},
        transport::{Context, HttpError},
        workspaces,
    },
    error::Result,
    workspace::data,
};

const MAX_REQUEST_BYTES: usize = 4096;

const UPGRADE_TIMEOUT: Duration = Duration::from_secs(3);

const CHECK_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) async fn open(
    mut request: Request<Incoming>,
    peer: Option<PeerDigest>,
    context: Context,
) -> Result<Response<Full<Bytes>>> {
    data::require_upgrade(request.headers())?;
    let peer = require_peer(peer)?;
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
    let plan = owner(
        &context,
        dispatch::ControlRequest::Worker {
            caller,
            call: Call::WorkspaceData(input),
        },
    )
    .await?;
    let plan: data::Plan = serde_json::from_slice(&plan)?;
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
                let check = dispatch::ControlRequest::WorkspaceDataCheck {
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
            _ = data::relay(&mut wire, &mut backend) => {},
        }
    });
    Ok(Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header("connection", "upgrade")
        .header("upgrade", data::PROTOCOL)
        .body(Full::new(Bytes::new()))
        .map_err(HttpError::from)?)
}
