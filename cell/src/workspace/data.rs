//! Authorize one fixed client-to-storage stream; guest bytes carry no authority.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::http::{Request, StatusCode};
use cell_protocol::workspace::{DataRequest, DataResponse, GrantSpec};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};

use super::{DetachMode, Grant, Intent, MountState};
use crate::cluster::attachments::{self, Broker, Operation, Target};
use crate::domain::{
    AttemptId, DesiredState, InstanceId, NodeId, WorkspaceAttachmentId, WorkspaceGrantId,
};
use crate::store::ControllerStore;

pub(crate) const VERSION: u32 = 1;
pub(crate) const PROTOCOL: &str = "cell-workspace-v1";
pub(crate) const GLOBAL_LIMIT: usize = 128;
pub(crate) const NODE_LIMIT: usize = 64;

pub(crate) fn require_worker(root: &Path, node: NodeId) -> io::Result<()> {
    attachments::require_capability(root, node)?;
    if crate::cluster::placement_candidates(root, &Default::default())?
        .iter()
        .any(|candidate| {
            candidate.node == node && candidate.report.workspace_data_version == Some(VERSION)
        })
    {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "worker does not advertise authenticated workspace data routes",
    ))
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Source {
    pub instance: InstanceId,
    pub attempt: AttemptId,
    pub attachment: WorkspaceAttachmentId,
    pub grant: WorkspaceGrantId,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Destination {
    Local { socket: PathBuf },
    Remote { target: Target },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Plan {
    pub destination: Destination,
    pub authority: GrantSpec,
}

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "workspace data no longer belongs to the authorized client, grant, or storage execution",
    )
}

pub(crate) fn authorize(
    store: &ControllerStore,
    source: Source,
    node: Option<NodeId>,
    opening: bool,
) -> io::Result<(super::Attachment, crate::domain::Instance)> {
    let attachment = store
        .workspace_attachment(source.attachment)
        .map_err(io::Error::other)?;
    let client = store
        .get(&source.instance.to_string())
        .map_err(io::Error::other)?;
    let workspace = store
        .workspace(&attachment.workspace.to_string())
        .map_err(io::Error::other)?;
    let storage = store
        .get(&workspace.storage.to_string())
        .map_err(io::Error::other)?;
    let Grant::Active { storage_attempt } = attachment.execution.grant else {
        return Err(denied());
    };
    if attachment.instance != source.instance
        || attachment.execution.attempt != source.attempt
        || attachment.execution.id != source.grant
        || client.attempt != source.attempt
        || client.worker != node
        || client.desired != DesiredState::Running
        || storage.attempt != storage_attempt
        || !matches!(
            attachment.intent,
            Intent::Attached
                | Intent::Detached {
                    mode: DetachMode::Graceful,
                    ..
                }
        )
        || matches!(
            attachment.execution.mount,
            MountState::Detached | MountState::Failed
        )
        || (opening && !super::client_ready(&client))
    {
        return Err(denied());
    }
    super::storage::check_instance(&storage)?;
    Ok((attachment, storage))
}

pub(crate) fn select(
    root: &Path,
    store: &ControllerStore,
    source: Source,
    node: Option<NodeId>,
) -> io::Result<Plan> {
    let (attachment, storage) = authorize(store, source, node, true)?;
    let destination = if let Some(node) = storage.worker {
        require_worker(root, node)?;
        let target = Target {
            node,
            instance: storage.id,
            attempt: storage.attempt,
        };
        check_destination(store, &target, source.attachment, source.grant)?;
        Destination::Remote { target }
    } else {
        Destination::Local {
            socket: super::storage::endpoint(root, &storage)?,
        }
    };
    Ok(Plan {
        destination,
        authority: super::runtime::grant_spec(&attachment, storage.attempt),
    })
}

pub(crate) fn check_destination(
    store: &ControllerStore,
    target: &Target,
    id: WorkspaceAttachmentId,
    grant: WorkspaceGrantId,
) -> io::Result<()> {
    let attachment = store.workspace_attachment(id).map_err(io::Error::other)?;
    let client = store
        .get(&attachment.instance.to_string())
        .map_err(io::Error::other)?;
    let (_, storage) = authorize(
        store,
        Source {
            instance: attachment.instance,
            attempt: attachment.execution.attempt,
            attachment: id,
            grant,
        },
        client.worker,
        false,
    )?;
    if storage.id != target.instance
        || storage.attempt != target.attempt
        || storage.worker != Some(target.node)
    {
        return Err(denied());
    }
    Ok(())
}

pub(crate) fn admit(
    socket: &Path,
    authority: &GrantSpec,
) -> io::Result<std::os::unix::net::UnixStream> {
    let mut wire = crate::host::connect_vsock(
        socket,
        cell_protocol::workspace::DATA_PORT,
        Duration::from_secs(3),
    )?;
    cell_protocol::write_frame(
        &mut wire,
        &DataRequest {
            version: cell_protocol::workspace::VERSION,
            storage_attempt: authority.storage_attempt.clone(),
            grant: authority.id.clone(),
            attempt: authority.attempt.clone(),
        },
    )?;
    match cell_protocol::read_frame::<DataResponse>(&mut wire)? {
        DataResponse::Connected { grant } if grant == authority.id => {}
        _ => return Err(denied()),
    }
    let socket = wire.into_socket();
    socket.set_read_timeout(None)?;
    socket.set_write_timeout(None)?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

pub(crate) async fn backend(
    plan: Plan,
    broker: Arc<Broker>,
) -> io::Result<crate::client::Attachment> {
    match plan.destination {
        Destination::Local { socket } => {
            let socket = tokio::task::spawn_blocking(move || admit(&socket, &plan.authority))
                .await
                .map_err(io::Error::other)??;
            Ok(Box::new(tokio::net::UnixStream::from_std(socket)?))
        }
        Destination::Remote { target } => Ok(Box::new(
            broker
                .open(
                    target,
                    Operation::WorkspaceData {
                        attachment: plan
                            .authority
                            .attachment
                            .parse()
                            .map_err(io::Error::other)?,
                        id: plan.authority.id.parse().map_err(io::Error::other)?,
                        grant: plan.authority,
                    },
                )
                .await?,
        )),
    }
}

struct Handshake(tokio::task::JoinHandle<()>);
impl Drop for Handshake {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(crate) async fn http_open<T>(
    stream: T,
    path: &str,
    body: &impl Serialize,
) -> io::Result<crate::client::Attachment>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let bytes = serde_json::to_vec(body).map_err(io::Error::other)?;
    if bytes.len() > 4096 {
        return Err(io::Error::other("workspace source request exceeds bound"));
    }
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(io::Error::other)?;
    let _handshake = Handshake(tokio::spawn(async move {
        let _ = connection.with_upgrades().await;
    }));
    let request = Request::builder()
        .method("POST")
        .uri(path)
        .header("host", "cell")
        .header("connection", "upgrade")
        .header("upgrade", PROTOCOL)
        .body(Full::new(Bytes::from(bytes)))
        .map_err(io::Error::other)?;
    let mut response = sender
        .send_request(request)
        .await
        .map_err(io::Error::other)?;
    if response.status() != StatusCode::SWITCHING_PROTOCOLS
        || response
            .headers()
            .get("upgrade")
            .is_none_or(|value| value != PROTOCOL)
    {
        let status = response.status();
        let body = Limited::new(response.into_body(), 4096)
            .collect()
            .await
            .map_err(io::Error::other)?
            .to_bytes();
        return Err(crate::error::BoundaryError::response(
            status.as_u16(),
            &body,
        ));
    }
    Ok(Box::new(TokioIo::new(
        hyper::upgrade::on(&mut response)
            .await
            .map_err(io::Error::other)?,
    )))
}

pub(crate) fn require_upgrade(headers: &axum::http::HeaderMap) -> io::Result<()> {
    if headers.get("upgrade").is_none_or(|value| value != PROTOCOL)
        || !headers
            .get("connection")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
            })
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "workspace data requires its HTTP upgrade protocol",
        ));
    }
    Ok(())
}

pub(crate) async fn relay<A, B>(left: &mut A, right: &mut B) -> io::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    // SFTP has no useful half-close. EOF from either endpoint terminates the
    // entire owned stream, including a peer that leaves its write half open.
    let (mut lr, mut lw) = tokio::io::split(left);
    let (mut rr, mut rw) = tokio::io::split(right);
    tokio::select! {
        result = tokio::io::copy(&mut lr, &mut rw) => result.map(|_| ()),
        result = tokio::io::copy(&mut rr, &mut lw) => result.map(|_| ()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt as _;

    #[tokio::test]
    async fn test_storage_eof_ends_a_stream_with_a_peer_write_half_open() -> io::Result<()> {
        let (_peer, mut source) = tokio::io::duplex(1024);
        let (mut storage, mut destination) = tokio::io::duplex(1024);
        storage.shutdown().await?;
        tokio::time::timeout(Duration::from_secs(1), relay(&mut source, &mut destination))
            .await
            .map_err(io::Error::other)??;
        Ok(())
    }
}
