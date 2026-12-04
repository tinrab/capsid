use std::{os::unix::net::UnixStream, path::Path, sync::Arc, time::Duration};

use capsid_attachment::{
    Broker, Operation, Target,
    workspace::{Source, authorize, check_destination, denied},
};
use capsid_client::Attachment;
use capsid_cluster_registry::placement::require_online_worker;
use capsid_error::{Error, Result};
use capsid_host::net::hop;
use capsid_model::NodeId;
use capsid_placement::node::Capability;
use capsid_protocol::{
    VERSION,
    ports::WORKSPACE_DATA,
    workspace::{DataRequest, DataResponse, GrantSpec},
};
use capsid_runtime::Channel;
use capsid_store::ControllerStore;
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    body::Bytes,
    http::{Request, StatusCode},
};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net, task,
};

use crate::{controller::grants::spec, storage};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

// The largest source request this side sends and the largest refusal body it reads.
const MAX_MESSAGE_BYTES: usize = 4096;

pub const PROTOCOL: &str = "capsid-workspace-v1";

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DataRoute {
    Local { channel: Channel },
    Remote { target: Target },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub destination: DataRoute,
    pub authority: GrantSpec,
}

pub fn select(
    store: &ControllerStore,
    root: &Path,
    source: Source,
    node: Option<NodeId>,
) -> Result<Plan> {
    let (attachment, storage) = authorize(store, source, node, true)?;
    let destination = if let Some(node) = storage.worker {
        require_online_worker(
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
            channel: storage::endpoint(root, &storage)?,
        }
    };
    Ok(Plan {
        destination,
        authority: spec(&attachment, storage.attempt),
    })
}

pub fn admit(channel: &Channel, authority: &GrantSpec) -> Result<UnixStream> {
    let mut wire = channel.connect(WORKSPACE_DATA, CONNECT_TIMEOUT)?;
    capsid_protocol::write_frame(
        &mut wire,
        &DataRequest {
            version: VERSION,
            storage_attempt: authority.storage_attempt,
            grant: authority.id,
            attempt: authority.attempt,
        },
    )?;
    match capsid_protocol::read_frame::<DataResponse>(&mut wire)? {
        DataResponse::Connected { grant } if grant == authority.id => {}
        _ => return Err(denied()),
    }

    let socket = wire.into_socket();
    socket.set_read_timeout(None)?;
    socket.set_write_timeout(None)?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

pub async fn backend(plan: Plan, broker: Arc<Broker>) -> Result<Attachment> {
    match plan.destination {
        DataRoute::Local { channel } => {
            let socket = task::spawn_blocking(move || admit(&channel, &plan.authority)).await??;
            Ok(Box::new(net::UnixStream::from_std(socket)?))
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

struct Handshake(task::JoinHandle<()>);

impl Drop for Handshake {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub async fn http_open<T>(stream: T, path: &str, body: &impl Serialize) -> Result<Attachment>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let bytes = serde_json::to_vec(body)?;
    if bytes.len() > MAX_MESSAGE_BYTES {
        return Err(Error::invalid("workspace source request exceeds bound"));
    }

    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|error| Error::internal("workspace data handshake failed").with_source(error))?;
    let _handshake = Handshake(task::spawn(async move {
        let _ = connection.with_upgrades().await;
    }));
    let request = Request::builder()
        .method("POST")
        .uri(path)
        .header("host", "capsid")
        .header("connection", "upgrade")
        .header("upgrade", PROTOCOL)
        .body(Full::new(Bytes::from(bytes)))
        .map_err(|error| Error::internal("workspace data request is invalid").with_source(error))?;
    let mut response = sender
        .send_request(request)
        .await
        .map_err(|error| Error::internal("workspace data request failed").with_source(error))?;
    if response.status() != StatusCode::SWITCHING_PROTOCOLS
        || response
            .headers()
            .get("upgrade")
            .is_none_or(|value| value != PROTOCOL)
    {
        let status = response.status();
        let body = Limited::new(response.into_body(), MAX_MESSAGE_BYTES)
            .collect()
            .await
            .map_err(|error| {
                Error::internal("workspace data refusal is unreadable").with_source(error)
            })?
            .to_bytes();
        return Err(Error::response(status, &body));
    }
    Ok(Box::new(TokioIo::new(
        hyper::upgrade::on(&mut response)
            .await
            .map_err(|error| Error::internal("workspace data upgrade failed").with_source(error))?,
    )))
}

pub fn require_upgrade(headers: &hyper::http::HeaderMap) -> Result<()> {
    if !hop::requests_upgrade(headers, PROTOCOL) {
        return Err(Error::invalid(
            "workspace data requires its HTTP upgrade protocol",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use capsid_model::{AttemptId, NodeId, ObservedState, RequestId, WorkspaceGrantId};
    use capsid_store::testing::{Result, workspace::Fixture};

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
            capsid_model::OperationKind::Stop,
        )?;
        assert!(data::authorize(&f.store, source, None, false).is_err());
        Ok(())
    }
}
