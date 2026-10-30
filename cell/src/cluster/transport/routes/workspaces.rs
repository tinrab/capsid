//! Upgrade a worker-authenticated source into one controller-selected data stream.
use super::require_peer;
use crate::cluster::transport::Context;
use axum::{
    body::Bytes,
    http::{Method, Request, Response, StatusCode},
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use std::{io, sync::Arc, time::Duration};

pub(super) async fn open(
    mut request: Request<Incoming>,
    peer: Option<String>,
    context: Context,
) -> io::Result<Response<Full<Bytes>>> {
    use crate::workspace::data;
    data::require_upgrade(request.headers())?;
    if request.method() != Method::POST {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "workspace data requires POST",
        ));
    }
    let peer = require_peer(peer)?;
    let source_peer = peer.clone();
    let upgrade = hyper::upgrade::on(&mut request);
    let bytes = Limited::new(request.into_body(), 4096)
        .collect()
        .await
        .map_err(io::Error::other)?
        .to_bytes()
        .to_vec();
    let input: crate::cluster::workspaces::Request =
        serde_json::from_slice(&bytes).map_err(io::Error::other)?;
    let source = input.source;
    let node = input.session.node;
    let Context {
        root: _,
        identity: _,
        operations,
        epoch,
        execution,
        attachments,
        ..
    } = context;
    let permit = attachments.data_permit(source.grant)?;
    let owner = Arc::clone(&execution);
    let plan = operations
        .run(move || {
            owner
                .get()
                .ok_or_else(|| io::Error::other("workspace controller owner is unavailable"))?
                .call(crate::cluster::dispatch::Request::WorkspaceData {
                    peer,
                    epoch,
                    body: bytes,
                })
        })
        .await?;
    let plan: data::Plan = serde_json::from_slice(&plan).map_err(io::Error::other)?;
    let mut backend = data::backend(plan, Arc::clone(&attachments)).await?;
    let broker = Arc::clone(&attachments);
    attachments.tasks.spawn(async move {
        let _permit = permit;
        let Ok(Ok(upgraded)) = tokio::time::timeout(Duration::from_secs(3), upgrade).await else {
            return;
        };
        let mut wire = TokioIo::new(upgraded);
        let monitor = async {
            loop {
                let owner = Arc::clone(&execution);
                let peer = source_peer.clone();
                if let Err(error) = operations
                    .run(move || {
                        owner
                            .get()
                            .ok_or_else(|| {
                                io::Error::other("workspace controller owner is unavailable")
                            })?
                            .call(crate::cluster::dispatch::Request::WorkspaceDataCheck {
                                peer,
                                source,
                                node,
                            })
                            .map(|_| ())
                    })
                    .await
                {
                    break Err::<(), io::Error>(error);
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        // Source heartbeat loss does not cancel an already-authorized data
        // stream. Desired state, grant identity, and storage fencing still do.
        tokio::select! {
            _ = broker.stopped() => {},
            _ = monitor => {},
            _ = data::relay(&mut wire, &mut backend) => {},
        }
    });
    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header("connection", "upgrade")
        .header("upgrade", data::PROTOCOL)
        .body(Full::new(Bytes::new()))
        .map_err(io::Error::other)
}
