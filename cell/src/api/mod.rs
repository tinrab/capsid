mod cache;
mod checkpoints;
mod cluster;
mod control;
mod images;
mod instances;
mod pools;
mod server;
mod templates;

mod actor;
mod attachments;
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

pub(crate) use attachments::{Purpose, Selection, select};
use cache::*;
use cluster::*;
use images::*;
use instances::*;
pub use server::serve;

use crate::runtime::Channel;

const UPLOAD_CONCURRENCY: u32 = 2;

pub const VERSION: u32 = 1;

pub const VERSION_HEADER: &str = "x-cell-api";

pub const FOLLOWER_HEADER: &str = "x-cell-follower";

const FILES_PROTOCOL: &str = "cell-files-v1";

const EXEC_PROTOCOL: &str = "cell-exec-v1";

const TCP_PROTOCOL: &str = "cell-tcp-v1";

use std::{
    collections::HashSet,
    num::NonZeroU16,
    os::fd::{AsFd, OwnedFd},
    path::PathBuf,
    sync::{Arc, Mutex, Weak, mpsc},
};

use axum::{
    Json,
    http::{StatusCode, header},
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
        AttemptId, EgressGrantId, IdempotentRequest, InstanceId, InstanceSpec, JobRunId, NodeId,
        OperationId, OperationKind, PolicyReference, PreparationId, RequestId, RunSpec, TransferId,
        WorkspaceAttachmentId,
    },
    drain::DrainRequest,
    egress::{
        access::PutRequest,
        grants::{CredentialRequest, OperationFilter, Request},
    },
    error::{Error, Result},
    guest::GuestCall,
    job::RetryRequest,
    job_group::SubmitRequest,
    ledger::{AppendRequest, Commits, SnapshotRequest},
    netns::NetworkOptions,
    pool::ClaimRequest,
    preparation::{BuilderConcurrency, ImportRequest},
    private_network::ConnectRequest,
    pruning::PruneRequest,
    pull::PullRequest,
    storage::ArtifactCache,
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

enum Action {
    PoolCreate(crate::pool::CreateRequest),
    Pools,
    Pool(String),
    PoolMutate(String, crate::pool::ChangeRequest),
    PoolClaim(String, ClaimRequest),
    PoolClaimLookup(String),
    PoolClaimCancel(String),
    PoolRelease(String, AttemptId),
    TemplateCreate(crate::template::CreateRequest),
    Templates,
    Template(String),
    TemplateRemove(String, IdempotentRequest),
    CheckpointCreate(crate::checkpoint::CreateRequest),
    Checkpoints,
    Checkpoint(String),
    CheckpointRestore(String, IdempotentRequest),
    CheckpointRemove(String, IdempotentRequest),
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
    GroupCancel(String, IdempotentRequest),
    GroupRemove(String, IdempotentRequest),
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
    EgressRevision(PolicyReference),
    EgressGrant(EgressGrantId),
    EgressInspection(EgressGrantId),
    EgressStatus(String),
    EgressOperations(EgressGrantId, OperationFilter, Option<RequestId>),
    EgressLocal(Box<Request>),
    EgressRevoke(EgressGrantId, IdempotentRequest),
    Node,
    NodePolicies,
    NodeLosses,
    NodeDrain(NodeId, Option<DrainRequest>),
    NodeResume(NodeId, IdempotentRequest),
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
    WorkloadRemove(String, IdempotentRequest),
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
    Start(String, InstanceRequest),
    Attempts(String, Option<AttemptId>),
    Mutation(String, InstanceRequest, OperationKind),
    CopyEndpoint(String, CopyRequest),
    RemoteManagementAccepted(AttemptId),
    RemoteManagementClose(AttemptId),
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
        reply: oneshot::Sender<Result<crate::management::State, Error>>,
    },
    ManagementClose {
        id: AttemptId,
        release: bool,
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

    async fn management_state(&self, id: AttemptId) -> Result<crate::management::State, Error> {
        self.control(|reply| Message::ManagementState { id, reply })
            .await
    }

    async fn management_close(&self, id: AttemptId, release: bool) -> Result<(), Error> {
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
