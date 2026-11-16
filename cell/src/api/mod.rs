mod cache;
mod checkpoints;
mod cluster;
mod control;
mod groups;
mod images;
mod instances;
mod networks;
mod pools;
mod server;
mod templates;
mod volumes;
mod workloads;

mod action;
mod actor;
mod attachments;
mod egress;
mod files;
mod ledgers;
mod peer;
mod registry_logins;
mod secrets;
mod tcp;
mod workspaces;

pub(crate) use action::{
    Action, CheckpointAction, EgressAction, GroupAction, ImageAction, InstanceAction, LedgerAction,
    NetworkAction, NodeAction, PoolAction, RegistryLoginAction, SecretAction, TemplateAction,
    VolumeAction, WorkloadAction, WorkspaceAction,
};
pub(crate) use attachments::{Purpose, Selection, select};
pub use cluster::Revocation;
pub use pools::Release as ClaimRelease;
pub use registry_logins::{Logout as RegistryLogout, RemoveRequest as RegistryLogoutRequest};
pub use server::serve;

pub use crate::cluster::attachments::Usage as AttachmentUsage;

const UPLOAD_CONCURRENCY: u32 = 2;

pub const VERSION_HEADER: &str = "x-cell-api";

pub const FOLLOWER_HEADER: &str = "x-cell-follower";

const FILES_PROTOCOL: &str = "cell-files-v1";

const EXEC_PROTOCOL: &str = "cell-exec-v1";

const TCP_PROTOCOL: &str = "cell-tcp-v1";

use std::{
    collections::HashSet,
    os::fd::{AsFd, OwnedFd},
    path::PathBuf,
    sync::{Arc, Mutex, Weak, mpsc},
    time::Duration,
};

use axum::{
    Json,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Semaphore, oneshot};

use crate::{
    cluster::{ControlRequest, Service, attachments::Target},
    domain::{AttemptId, InstanceId, InstanceSpec, NodeId, RequestId, RunSpec, TransferId},
    egress::grants::CredentialRequest,
    error::{Error, Result},
    ledger::Commits,
    management::{self, Disposal},
    netns::NetworkOptions,
    preparation::BuilderConcurrency,
    runtime::Channel,
    storage::ArtifactCache,
    supervisor::RuntimeMode,
};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,

    pub request_id: RequestId,

    pub spec: InstanceSpec,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,

    pub request_id: RequestId,

    pub run: RunSpec,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Health {
    pub api_version: u32,

    pub mode: RuntimeMode,

    pub managed_secret_key_configured: bool,

    #[serde(default)]
    pub remote_attachment_channels: Option<AttachmentUsage>,

    pub max_published_ports: usize,

    pub max_routed_targets: usize,

    pub historical_attempt_capacity: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceRequest {
    pub request_id: RequestId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum StartReply {
    Waiting { instance: InstanceId },
    Accepted { operation: crate::domain::Operation },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,

    pub request_id: RequestId,

    pub argv: Vec<String>,

    #[serde(default)]
    pub overrides: cell_protocol::ExecOverrides,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecSessionRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,

    pub request_id: RequestId,

    pub argv: Vec<String>,

    #[serde(default)]
    pub overrides: cell_protocol::ExecOverrides,

    pub options: cell_protocol::session::Options,

    #[serde(default)]
    pub initial_size: Option<cell_protocol::session::Size>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CopyRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,

    pub request_id: RequestId,

    pub action: cell_protocol::copy::Action,
}

#[derive(Serialize, Deserialize)]
struct GuestEndpoint {
    channel: Channel,
    attempt: String,
    request_id: String,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum CopyTarget {
    ManagedRemote {
        target: Target,
    },
    Complete {
        receipt: cell_protocol::copy::Receipt,
    },
    Remote {
        target: Target,
    },
    Running {
        endpoint: GuestEndpoint,
    },
    Waiting {
        instance: InstanceId,
    },
    Managed {
        attempt: AttemptId,
        staging: PathBuf,
    },
}

#[derive(Clone)]
struct PeerSocket(Option<Arc<OwnedFd>>);

impl
    axum::extract::connect_info::Connected<
        axum::serve::IncomingStream<'_, tokio::net::UnixListener>,
    > for PeerSocket
{
    fn connect_info(stream: axum::serve::IncomingStream<'_, tokio::net::UnixListener>) -> Self {
        Self(stream.io().as_fd().try_clone_to_owned().ok().map(Arc::new))
    }
}

#[derive(Clone)]
struct ApiState {
    secret_key_configured: bool,
    cluster: Arc<Service>,
    root: Arc<PathBuf>,
    sender: Arc<mpsc::SyncSender<Message>>,
    uploads: Arc<Semaphore>,
    sessions: Arc<Semaphore>,
    copies: Arc<Semaphore>,
    egress_calls: Arc<Semaphore>,
    management_attachments: Arc<Mutex<HashSet<AttemptId>>>,
    mode: RuntimeMode,
    cache: ArtifactCache,

    commits: Arc<Commits>,
}

enum Message {
    EgressCredential {
        request: CredentialRequest,
        reply: oneshot::Sender<Result<crate::secrets::Value, Error>>,
    },
    Attachment {
        target: String,
        attempt: Option<AttemptId>,
        purpose: Purpose,
        reply: oneshot::Sender<Result<Selection, Error>>,
    },
    ManagementState {
        id: AttemptId,
        reply: oneshot::Sender<Result<management::State, Error>>,
    },
    ManagementClose {
        id: AttemptId,
        disposal: Disposal,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    Api {
        action: Box<Action>,
        reply: oneshot::Sender<Result<Value, Error>>,
    },
    Worker {
        request: ControlRequest,
        reply: oneshot::Sender<Result<Vec<u8>>>,
    },
    PeerProfile {
        config: Box<cell_p2p::Config>,
        reply: oneshot::Sender<Result<()>>,
    },
}

#[derive(Clone)]
pub(crate) struct ExecutionHandle {
    sender: Weak<mpsc::SyncSender<Message>>,

    pub(crate) commits: Arc<Commits>,
}

impl ExecutionHandle {
    pub(crate) fn call(&self, request: ControlRequest) -> Result<Vec<u8>> {
        self.request(|reply| Message::Worker { request, reply })
    }

    pub(crate) fn configure_peer(&self, config: cell_p2p::Config) -> Result<()> {
        self.request(|reply| Message::PeerProfile {
            config: Box::new(config),
            reply,
        })
    }

    fn request<T>(&self, message: impl FnOnce(oneshot::Sender<Result<T>>) -> Message) -> Result<T> {
        let sender = self
            .sender
            .upgrade()
            .ok_or_else(|| Error::internal("controller execution owner is unavailable"))?;
        let (reply, response) = oneshot::channel();
        sender
            .try_send(message(reply))
            .map_err(|_| Error::busy("controller execution queue is full"))?;
        response
            .blocking_recv()
            .map_err(|_| Error::internal("controller execution owner stopped before responding"))?
    }
}

fn encode(value: impl Serialize) -> Result<Value, Error> {
    serde_json::to_value(value)
        .map_err(|error| Error::internal("API response encoding failed").with_source(error))
}

fn switching_protocols(protocol: &'static str) -> Response {
    (
        StatusCode::SWITCHING_PROTOCOLS,
        [(header::CONNECTION, "upgrade"), (header::UPGRADE, protocol)],
    )
        .into_response()
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.category().status())
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        (status, Json(self)).into_response()
    }
}

impl ApiState {
    async fn control<R>(
        &self,
        message: impl FnOnce(oneshot::Sender<Result<R, Error>>) -> Message,
    ) -> Result<R, Error> {
        let (reply, response) = oneshot::channel();
        self.sender
            .try_send(message(reply))
            .map_err(|_| Error::busy("control queue is full or worker is unavailable"))?;
        response.await.map_err(|_| {
            Error::busy("worker stopped before responding; mutation outcome may be uncertain")
        })?
    }

    async fn call(&self, action: Action) -> Result<Json<Value>, Error> {
        self.control(|reply| Message::Api {
            action: Box::new(action),
            reply,
        })
        .await
        .map(Json)
    }

    async fn management_state(&self, id: AttemptId) -> Result<management::State, Error> {
        self.control(|reply| Message::ManagementState { id, reply })
            .await
    }

    async fn management_close(&self, id: AttemptId, disposal: Disposal) -> Result<(), Error> {
        self.control(|reply| Message::ManagementClose {
            id,
            disposal,
            reply,
        })
        .await
    }
}

#[derive(Default)]
pub struct DaemonOptions {
    pub secret_key_file: Option<PathBuf>,

    pub guest_assets: Option<PathBuf>,

    pub cache_limit_bytes: Option<u64>,

    pub builder_concurrency: BuilderConcurrency,

    pub registry: cell_registry::RegistryOptions,

    pub network: NetworkOptions,
}

pub(crate) fn transfer(headers: &HeaderMap) -> Result<Option<TransferId>, Error> {
    headers
        .get("x-cell-transfer")
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse().ok())
                .ok_or_else(|| Error::invalid("invalid transfer session ID"))
        })
        .transpose()
}

pub(crate) async fn client_disconnected(descriptor: Arc<OwnedFd>) -> Result<()> {
    loop {
        let mut poll = [rustix::event::PollFd::new(
            descriptor.as_ref(),
            rustix::event::PollFlags::RDHUP,
        )];
        rustix::event::poll(
            &mut poll,
            Some(&rustix::event::Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            }),
        )?;
        if poll[0].revents().intersects(
            rustix::event::PollFlags::RDHUP
                | rustix::event::PollFlags::HUP
                | rustix::event::PollFlags::ERR,
        ) {
            return Ok::<(), Error>(());
        }

        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub(crate) trait AttachmentStream:
    tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send
{
}

impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> AttachmentStream for T {}

pub(crate) async fn proxy_session(
    upgraded: hyper::upgrade::Upgraded,
    mut guest: impl AttachmentStream,
    descriptor: Arc<OwnedFd>,
) -> Result<()> {
    let mut client = hyper_util::rt::TokioIo::new(upgraded);
    let relay = async {
        tokio::io::copy_bidirectional_with_sizes(&mut client, &mut guest, 8192, 8192)
            .await
            .map(|_| ())
    };
    tokio::select! {
        result = relay => Ok(result?),
        result = client_disconnected(descriptor) => Ok(result?),
    }
}

#[cfg(test)]
mod tests;
