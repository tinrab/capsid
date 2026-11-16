mod cache;
mod checkpoints;
mod cluster;
mod control;
mod images;
mod instances;
mod pools;
mod server;
mod templates;

use cache::*;
use cluster::*;
use images::*;
use instances::*;
pub use server::serve;

use crate::runtime::Channel;

mod actor;
mod attachments;

pub(crate) use attachments::{Purpose, Selection, select};

mod egress;
mod files;
mod job_groups;
mod ledgers;
mod peer;
mod private_network;
mod registry_logins;
mod secrets;
mod tcp;
mod workspaces;

const UPLOAD_CONCURRENCY: u32 = 2;

pub const VERSION: u32 = 1;

pub const VERSION_HEADER: &str = "x-cell-api";

pub const FOLLOWER_HEADER: &str = "x-cell-follower";

use std::{
    collections::HashSet,
    io,
    num::NonZeroU16,
    os::fd::{AsFd, OwnedFd},
    path::PathBuf,
    sync::{Arc, Mutex, Weak, mpsc},
};

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Semaphore, oneshot};

use crate::{
    admission::UploadAllocation,
    autoscale::queue::Report,
    cluster::{ControlRequest, Service, attachments::Target},
    domain::{
        AttemptId, EgressGrantId, InstanceId, InstanceSpec, JobRunId, NodeId, OperationId,
        OperationKind, PreparationId, RequestId, RunSpec, TransferId, WorkspaceAttachmentId,
    },
    drain::{DrainRequest, ResumeRequest},
    egress::{
        NetworkOptions,
        access::{PutRequest, Reference},
        grants::{CredentialRequest, OperationFilter, Request, RevokeRequest},
    },
    error::{BoundaryError, Category},
    guest::GuestCall,
    job::RetryRequest,
    job_group::SubmitRequest,
    ledger::{AppendRequest, Commits, SnapshotRequest},
    pool::ClaimRequest,
    preparation::{BuilderConcurrency, ImportRequest},
    private_network::ConnectRequest,
    pruning::PruneRequest,
    pull::PullRequest,
    runs::RunError,
    storage::ArtifactCache,
    store::StoreError,
    supervisor::RuntimeMode,
    workload::{DeployRequest, RollbackRequest, ScaleRequest},
    workspace::{AttachRequest, DetachRequest, data::Source},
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MutationRequest {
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

enum Action {
    PoolCreate(crate::pool::CreateRequest),
    Pools,
    Pool(String),
    PoolMutate(String, crate::pool::MutationRequest),
    PoolClaim(String, ClaimRequest),
    PoolClaimLookup(String),
    PoolClaimCancel(String),
    PoolRelease(String, AttemptId),
    TemplateCreate(crate::template::CreateRequest),
    Templates,
    Template(String),
    TemplateRemove(String, crate::template::RemoveRequest),
    CheckpointCreate(crate::checkpoint::CreateRequest),
    Checkpoints,
    Checkpoint(String),
    CheckpointRestore(String, crate::checkpoint::MutationRequest),
    CheckpointRemove(String, crate::checkpoint::MutationRequest),
    WorkspaceData(Source),
    WorkspaceDataCheck(Source),
    WorkspaceCreate(crate::workspace::CreateRequest),
    Workspaces,
    Workspace(String),
    WorkspaceAttach(String, AttachRequest),
    WorkspaceAttachment(WorkspaceAttachmentId),
    WorkspaceDetach(WorkspaceAttachmentId, DetachRequest),
    WorkspaceRemove(String, RequestId),
    GroupCreate(crate::job_group::CreateRequest),
    Groups,
    Group(String),
    GroupSubmit(String, SubmitRequest),
    GroupCancel(String, crate::job_group::MutationRequest),
    GroupRemove(String, crate::job_group::MutationRequest),
    PrivateConnect(ConnectRequest),
    NetworkCreate(crate::private_network::CreateRequest),
    Networks,
    Network(String),
    NetworkStatus(String),
    NetworkRemove(String, RequestId),
    LedgerCreate(crate::ledger::CreateRequest),
    Ledgers,
    Controllers,
    ControllerRemove(u64),
    Ledger(String),
    LedgerRemove(String, RequestId),
    LedgerAppend(String, AppendRequest),
    LedgerRead(String, crate::ledger::Query),
    Guest(GuestCall),
    LedgerSnapshot(String, SnapshotRequest),
    SecretPut(secrets::Put),
    Secrets,
    Secret(String),
    RegistryLoginPut(crate::store::RegistryLogin),
    RegistryLogins,
    RegistryLoginRemove(String),
    EgressPut(PutRequest),
    EgressRemove(crate::egress::access::RemoveRequest),
    EgressList(Option<String>),
    EgressNamed(String),
    EgressRevision(Reference),
    EgressGrant(EgressGrantId),
    EgressInspection(EgressGrantId),
    EgressStatus(String),
    EgressOperations(EgressGrantId, OperationFilter, Option<RequestId>),
    EgressLocal(Box<Request>),
    EgressRevoke(EgressGrantId, RevokeRequest),
    Node,
    NodePolicies,
    NodeLosses,
    NodeDrain(NodeId, Option<DrainRequest>),
    NodeResume(NodeId, ResumeRequest),
    ReserveUpload(u64, oneshot::Sender<UploadAllocation>),
    TcpAttach(String, NonZeroU16),
    Deploy(DeployRequest),
    Workloads,
    Workload(String),
    WorkloadRevisions(String),
    JobRuns(String),
    JobRun(String, JobRunId),
    JobRetry(String, RetryRequest),
    WorkloadRollback(String, RollbackRequest),
    WorkloadScale(String, ScaleRequest),
    Autoscale(String, crate::autoscale::Mutation),
    AutoscaleQueue(String),
    AutoscaleQueueMutation(String, crate::autoscale::queue::Mutation),
    AutoscaleQueueReport(String, Report),
    WorkloadRemove(String, crate::workload::RemoveRequest),
    VolumeCreate(crate::volume::CreateRequest),
    Volumes,
    Volume(String),
    VolumeRemove(String, RequestId),
    Pull(PullRequest),
    PullStatus(RequestId),
    Run(RunRequest),
    RunStatus(RequestId),
    CancelRun(RequestId),
    Prune(PruneRequest),
    PruneStatus(RequestId),
    ImportImage(ImportRequest, Option<TransferId>),
    Images,
    Image(String),
    Preparation(PreparationId),
    Create(CreateRequest, Option<TransferId>),
    List,
    Get(String),
    Operation(OperationId),
    Start(String, MutationRequest),
    Attempts(String, Option<AttemptId>),
    Mutation(String, MutationRequest, OperationKind),
    CopyEndpoint(String, CopyRequest),
    RemoteManagementAccepted(AttemptId),
    RemoteManagementClose(AttemptId),
}

enum Message {
    EgressCredential {
        request: CredentialRequest,
        reply: oneshot::Sender<Result<crate::secrets::Value, ApiError>>,
    },
    Attachment {
        target: String,
        attempt: Option<AttemptId>,
        purpose: Purpose,
        reply: oneshot::Sender<Result<Selection, ApiError>>,
    },
    ManagementState {
        id: AttemptId,
        reply: oneshot::Sender<Result<crate::management::State, ApiError>>,
    },
    ManagementClose {
        id: AttemptId,
        release: bool,
        reply: oneshot::Sender<Result<(), ApiError>>,
    },
    Api {
        action: Box<Action>,
        reply: oneshot::Sender<Result<Value, ApiError>>,
    },
    Worker {
        request: ControlRequest,
        reply: oneshot::Sender<io::Result<Vec<u8>>>,
    },
    PeerProfile {
        config: Box<cell_p2p::Config>,
        reply: oneshot::Sender<io::Result<()>>,
    },
}

#[derive(Clone)]
pub(crate) struct ExecutionHandle {
    sender: Weak<mpsc::SyncSender<Message>>,

    pub(crate) commits: Arc<Commits>,
}

impl ExecutionHandle {
    pub(crate) fn call(&self, request: ControlRequest) -> io::Result<Vec<u8>> {
        self.request(|reply| Message::Worker { request, reply })
    }

    pub(crate) fn configure_peer(&self, config: cell_p2p::Config) -> io::Result<()> {
        self.request(|reply| Message::PeerProfile {
            config: Box::new(config),
            reply,
        })
    }

    fn request<T>(
        &self,
        message: impl FnOnce(oneshot::Sender<io::Result<T>>) -> Message,
    ) -> io::Result<T> {
        let sender = self
            .sender
            .upgrade()
            .ok_or_else(|| io::Error::other("controller execution owner is unavailable"))?;
        let (reply, response) = oneshot::channel();
        sender.try_send(message(reply)).map_err(|_| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "controller execution queue is full",
            )
        })?;
        response.blocking_recv().map_err(io::Error::other)?
    }
}

fn encode(value: impl Serialize) -> Result<Value, ApiError> {
    serde_json::to_value(value)
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))
}

struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(BoundaryError::new(
                Category::from_status(self.0.as_u16()),
                self.1,
            )),
        )
            .into_response()
    }
}

impl From<io::Error> for ApiError {
    fn from(error: io::Error) -> Self {
        let category = Category::from_io(&error);
        Self(
            StatusCode::from_u16(category.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            error.to_string(),
        )
    }
}

impl From<StoreError> for ApiError {
    fn from(error: StoreError) -> Self {
        let error = BoundaryError::from(error);
        Self(
            StatusCode::from_u16(error.code.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            error.error,
        )
    }
}

impl From<RunError> for ApiError {
    fn from(error: RunError) -> Self {
        match error {
            RunError::Store(error) => error.into(),
            RunError::Io(error) => error.into(),
        }
    }
}

impl ApiState {
    async fn control<R>(
        &self,
        message: impl FnOnce(oneshot::Sender<Result<R, ApiError>>) -> Message,
    ) -> Result<R, ApiError> {
        let (reply, response) = oneshot::channel();
        self.sender.try_send(message(reply)).map_err(|_| {
            ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "control queue is full or worker is unavailable".into(),
            )
        })?;
        response.await.map_err(|_| {
            ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "worker stopped before responding; mutation outcome may be uncertain".into(),
            )
        })?
    }

    async fn call(&self, action: Action) -> Result<Json<Value>, ApiError> {
        self.control(|reply| Message::Api {
            action: Box::new(action),
            reply,
        })
        .await
        .map(Json)
    }

    async fn management_state(&self, id: AttemptId) -> Result<crate::management::State, ApiError> {
        self.control(|reply| Message::ManagementState { id, reply })
            .await
    }

    async fn management_close(&self, id: AttemptId, release: bool) -> Result<(), ApiError> {
        self.control(|reply| Message::ManagementClose { id, release, reply })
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

#[cfg(test)]
mod tests;
