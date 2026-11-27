use std::{io, os::unix::net::UnixStream, path::Path, sync::Arc, time::Duration};

use cell_client::Attachment;
use cell_host::net::hop;
use cell_model::{
    AttemptId, DesiredState, Instance, InstanceId, NodeId, WorkspaceAttachmentId, WorkspaceGrantId,
    workspace::{self, DetachMode, Grant, Intent, MountState},
};
use cell_protocol::workspace::{DataRequest, DataResponse, GrantSpec};
use cell_store::{ControllerStore, node::Capability};
use cell_vmm::Channel;
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    body::Bytes,
    http::{Request, StatusCode},
};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::{
    attachment::{Broker, Operation, Target},
    cluster,
    error::{Error, Result},
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) const PROTOCOL: &str = "cell-workspace-v1";
pub(crate) const GLOBAL_LIMIT: usize = 128;
pub(crate) const NODE_LIMIT: usize = 64;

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
pub(crate) enum DataRoute {
    Local { channel: Channel },
    Remote { target: Target },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Plan {
    pub destination: DataRoute,
    pub authority: GrantSpec,
}

fn denied() -> io::Error {
    Error::denied(
        "workspace data no longer belongs to the authorized client, grant, or storage execution",
    )
    .into()
}

pub(crate) fn authorize(
    store: &ControllerStore,
    source: Source,
    node: Option<NodeId>,
    opening: bool,
) -> io::Result<(workspace::Attachment, Instance)> {
    let attachment = store.find_workspace_attachment(source.attachment)?;
    let client = store.find_instance(source.instance)?;
    let workspace = store.find_workspace(attachment.workspace)?;
    let storage = store.find_instance(workspace.storage)?;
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
        || (opening && !workspace::client_ready(&client))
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
        cluster::require_online_worker(
            store,
            root,
            node,
            &[Capability::Attachments, Capability::WorkspaceData],
        )?;
        let target = Target {
            node,
            instance: storage.id,
            attempt: storage.attempt,
        };
        check_destination(store, &target, source.attachment, source.grant)?;
        DataRoute::Remote { target }
    } else {
        DataRoute::Local {
            channel: super::storage::endpoint(root, &storage)?,
        }
    };
    Ok(Plan {
        destination,
        authority: super::controller::grant_spec(&attachment, storage.attempt),
    })
}

pub(crate) fn check_destination(
    store: &ControllerStore,
    target: &Target,
    id: WorkspaceAttachmentId,
    grant: WorkspaceGrantId,
) -> io::Result<()> {
    let attachment = store.find_workspace_attachment(id)?;
    let client = store.find_instance(attachment.instance)?;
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

pub(crate) fn admit(channel: &Channel, authority: &GrantSpec) -> io::Result<UnixStream> {
    let mut wire = channel.connect(cell_protocol::ports::WORKSPACE_DATA, CONNECT_TIMEOUT)?;
    cell_protocol::write_frame(
        &mut wire,
        &DataRequest {
            version: cell_protocol::VERSION,
            storage_attempt: authority.storage_attempt,
            grant: authority.id,
            attempt: authority.attempt,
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

pub(crate) async fn backend(plan: Plan, broker: Arc<Broker>) -> io::Result<Attachment> {
    match plan.destination {
        DataRoute::Local { channel } => {
            let socket = tokio::task::spawn_blocking(move || admit(&channel, &plan.authority))
                .await
                .map_err(io::Error::other)??;
            Ok(Box::new(tokio::net::UnixStream::from_std(socket)?))
        }
        DataRoute::Remote { target } => Ok(Box::new(
            broker
                .open(
                    target,
                    Operation::WorkspaceData {
                        attachment: plan.authority.attachment,
                        id: plan.authority.id,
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
) -> io::Result<Attachment>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let bytes = serde_json::to_vec(body).map_err(io::Error::other)?;
    if bytes.len() > 4096 {
        return Err(Error::invalid("workspace source request exceeds bound").into());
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
        return Err(Error::response(status.as_u16(), &body).into());
    }
    Ok(Box::new(TokioIo::new(
        hyper::upgrade::on(&mut response)
            .await
            .map_err(io::Error::other)?,
    )))
}

pub(crate) fn require_upgrade(headers: &hyper::http::HeaderMap) -> Result<()> {
    if !hop::requests_upgrade(headers, PROTOCOL) {
        return Err(Error::invalid(
            "workspace data requires its HTTP upgrade protocol",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use cell_model::{AttemptId, NodeId, ObservedState, RequestId, WorkspaceGrantId};
    use cell_store::testing::{Result, workspace::Fixture};

    use super::{self as data, Source};

    #[test]
    fn test_data_admission_rejects_foreign_source_grant_and_attempt() -> Result {
        let mut f = Fixture::create()?;
        let mount = f.mount()?;
        for instance in [&f.client, &f.storage] {
            f.store.observe_instance(
                instance.id,
                instance.attempt,
                ObservedState::Running {
                    application_ready: true,
                    readiness: None,
                },
            )?;
        }
        let source = Source {
            instance: f.client.id,
            attempt: f.client.attempt,
            attachment: mount.id,
            grant: mount.execution.id,
        };
        assert!(data::authorize(&f.store, source, None, true).is_ok());
        assert!(data::authorize(&f.store, source, Some(NodeId::new()), true).is_err());
        for forged in [
            Source {
                grant: WorkspaceGrantId::new(),
                ..source
            },
            Source {
                attempt: AttemptId::new(),
                ..source
            },
            Source {
                instance: f.storage.id,
                ..source
            },
        ] {
            assert!(data::authorize(&f.store, forged, None, true).is_err());
        }
        f.store
            .begin_workspace_revocation(mount.id, mount.execution.id)?;
        assert!(data::authorize(&f.store, source, None, true).is_err());
        Ok(())
    }

    #[test]
    fn test_data_stream_survives_unknown_client_observation_but_new_admission_waits() -> Result {
        let mut f = Fixture::create()?;
        let mount = f.mount()?;
        for instance in [&f.client, &f.storage] {
            f.store.observe_instance(
                instance.id,
                instance.attempt,
                ObservedState::Running {
                    application_ready: true,
                    readiness: None,
                },
            )?;
        }
        let source = Source {
            instance: f.client.id,
            attempt: f.client.attempt,
            attachment: mount.id,
            grant: mount.execution.id,
        };
        f.store.observe_instance(
            f.client.id,
            f.client.attempt,
            ObservedState::Unknown {
                reason: "control partition".into(),
            },
        )?;
        assert!(data::authorize(&f.store, source, None, false).is_ok());
        assert!(data::authorize(&f.store, source, None, true).is_err());
        f.store.request_operation(
            f.client.id,
            RequestId::new(),
            cell_model::OperationKind::Stop,
        )?;
        assert!(data::authorize(&f.store, source, None, false).is_err());
        Ok(())
    }
}
