//! Versioned local HTTP API with a bounded queue to a single control-state owner.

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
use control::{dispatch, refresh_admission};
use images::*;
use instances::*;
pub use server::serve;

mod attachments;
pub(crate) use attachments::{Selection, select};
mod egress;
mod files;
mod job_groups;
mod ledgers;
mod peer;
mod private_network;
mod secrets;
mod tcp;
mod workspaces;

const UPLOAD_CONCURRENCY: u32 = 2;

/// Local API contract shared by the CLI, roles, and helpers built from this crate.
pub const VERSION: u32 = 1;
/// Request header naming the caller's API version. A different version is rejected.
pub const VERSION_HEADER: &str = "x-cell-api";
/// Present on replies from a controller that does not lead; its value is the
/// leader's address, or empty when unknown.
pub const FOLLOWER_HEADER: &str = "x-cell-follower";

use std::{
    fs::{self, File},
    io,
    os::{
        fd::{AsFd, OwnedFd},
        unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    },
    path::PathBuf,
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::{
    io::AsyncWriteExt,
    sync::{Semaphore, oneshot},
};

use crate::{
    domain::{
        AttemptId, InstanceId, InstanceSpec, ObservedState, OperationId, OperationKind,
        PreparationId, RequestId, RunSpec, TransferId,
    },
    host, image,
    preparation::{ImageJobs, ImportRequest},
    pruning::{PruneRequest, Pruner},
    pull::{PullJobs, PullRequest},
    storage::{ArtifactCache, ObjectSpec, WriterKind},
    store::{ControllerStore, StoreError},
    supervisor::{RuntimeMode, SupervisorConfig},
    worker::{DriverPaths, Worker},
};

/// Creation request. Client filesystem paths never cross the API boundary.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    /// Explicit enrolled target; absent selects the controller-local worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<crate::domain::NodeId>,
    /// Stable identity across retries.
    pub request_id: RequestId,
    /// Resolved configuration referring to an imported content identity.
    pub spec: InstanceSpec,
}

/// Named-image launch input. The daemon owns its one-time name resolution.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunRequest {
    /// Explicit enrolled target; absent selects the controller-local worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<crate::domain::NodeId>,
    /// Stable identity for the original input, independent of current image names.
    pub request_id: RequestId,
    /// Launch overrides and requested name, before image defaults are applied.
    pub run: RunSpec,
}

/// Idempotent lifecycle mutation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MutationRequest {
    /// Stable identity across retries.
    pub request_id: RequestId,
    /// Optional precondition for a client attached to one particular attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum StartReply {
    Waiting { instance: InstanceId },
    Accepted { operation: crate::domain::Operation },
}

/// Noninteractive exec creation request.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecRequest {
    /// Selected VM boot. Required for remote execution and retained on retry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,
    /// Stable command-creation identity for retries within the current boot.
    pub request_id: RequestId,
    /// Argument array, including the executable.
    pub argv: Vec<String>,
    /// Optional image-local process and environment overrides.
    #[serde(default)]
    pub overrides: cell_protocol::ExecOverrides,
}

/// A command whose lifetime is independent of its streaming attachments.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecSessionRequest {
    /// Selected VM boot. Required for remote execution and retained on retry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,
    /// Stable identity, shared with noninteractive exec requests.
    pub request_id: RequestId,
    /// Executable and arguments.
    pub argv: Vec<String>,
    /// Image-local identity, directory, and environment overrides.
    #[serde(default)]
    pub overrides: cell_protocol::ExecOverrides,
    /// Immutable terminal and input choices.
    pub options: cell_protocol::session::Options,
    /// Initial terminal dimensions, applied before the executable starts.
    #[serde(default)]
    pub initial_size: Option<cell_protocol::session::Size>,
}

/// File transfer input. Host paths are owned entirely by the invoking client.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CopyRequest {
    /// Pin the application boot. Required for live copy on an enrolled worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,
    /// Stable mutation identity for an upload and its later receipt lookup.
    pub request_id: RequestId,
    /// Selected guest path and, for uploads, complete source identity.
    pub action: cell_protocol::copy::Action,
}

#[derive(Serialize, Deserialize)]
struct GuestEndpoint {
    socket: PathBuf,
    attempt: String,
    request_id: String,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum CopyTarget {
    ManagedRemote {
        target: crate::cluster::attachments::Target,
    },
    Complete {
        receipt: cell_protocol::copy::Receipt,
    },
    Remote {
        target: crate::cluster::attachments::Target,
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
    cluster: Arc<crate::cluster::Service>,
    root: Arc<PathBuf>,
    sender: Arc<mpsc::SyncSender<Message>>,
    uploads: Arc<Semaphore>,
    sessions: Arc<Semaphore>,
    copies: Arc<Semaphore>,
    egress_calls: Arc<Semaphore>,
    management_attachments: Arc<std::sync::Mutex<std::collections::HashSet<AttemptId>>>,
    mode: RuntimeMode,
    cache: ArtifactCache,
}

enum Action {
    PoolCreate(crate::pool::CreateRequest),
    Pools,
    Pool(String),
    PoolMutate(String, crate::pool::MutationRequest),
    PoolClaim(String, crate::pool::ClaimRequest),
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
    WorkspaceData(crate::workspace::data::Source),
    WorkspaceDataCheck(crate::workspace::data::Source),
    WorkspaceCreate(crate::workspace::CreateRequest),
    Workspaces,
    Workspace(String),
    WorkspaceAttach(String, crate::workspace::AttachRequest),
    WorkspaceAttachment(crate::domain::WorkspaceAttachmentId),
    WorkspaceDetach(
        crate::domain::WorkspaceAttachmentId,
        crate::workspace::DetachRequest,
    ),
    WorkspaceRemove(String, RequestId),
    GroupCreate(crate::job_group::CreateRequest),
    Groups,
    Group(String),
    GroupSubmit(String, crate::job_group::SubmitRequest),
    GroupCancel(String, crate::job_group::MutationRequest),
    GroupRemove(String, crate::job_group::MutationRequest),
    PrivateConnect(crate::private_network::ConnectRequest),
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
    LedgerAppend(String, crate::ledger::AppendRequest),
    LedgerRead(String, crate::ledger::Query),
    Guest(crate::guest::GuestCall),
    LedgerSnapshot(String, crate::ledger::SnapshotRequest),
    SecretPut(secrets::Put),
    Secrets,
    Secret(String),
    EgressPut(crate::egress::access::PutRequest),
    EgressRemove(crate::egress::access::RemoveRequest),
    EgressList(Option<String>),
    EgressNamed(String),
    EgressRevision(crate::egress::access::Reference),
    EgressGrant(crate::domain::EgressGrantId),
    EgressInspection(crate::domain::EgressGrantId),
    EgressStatus(String),
    EgressOperations(
        crate::domain::EgressGrantId,
        crate::egress::grants::OperationFilter,
        Option<RequestId>,
    ),
    EgressLocal(Box<crate::egress::grants::Request>),
    EgressRevoke(
        crate::domain::EgressGrantId,
        crate::egress::grants::RevokeRequest,
    ),
    Node,
    NodePolicies,
    NodeLosses,
    NodeDrain(crate::domain::NodeId, Option<crate::drain::DrainRequest>),
    NodeResume(crate::domain::NodeId, crate::drain::ResumeRequest),
    ReserveUpload(u64, oneshot::Sender<crate::admission::UploadAllocation>),
    TcpAttach(String, std::num::NonZeroU16),
    Deploy(crate::workload::DeployRequest),
    Workloads,
    Workload(String),
    WorkloadRevisions(String),
    JobRuns(String),
    JobRun(String, crate::domain::JobRunId),
    JobRetry(String, crate::job::RetryRequest),
    WorkloadRollback(String, crate::workload::RollbackRequest),
    WorkloadScale(String, crate::workload::ScaleRequest),
    Autoscale(String, crate::autoscale::Mutation),
    AutoscaleQueue(String),
    AutoscaleQueueMutation(String, crate::autoscale::queue::Mutation),
    AutoscaleQueueReport(String, crate::autoscale::queue::Report),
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
    Logs(String, u64, bool, Option<AttemptId>),
}

enum Message {
    EgressCredential {
        request: crate::egress::grants::CredentialRequest,
        reply: oneshot::Sender<Result<crate::secrets::Value, ApiError>>,
    },
    Attachment {
        target: String,
        attempt: Option<AttemptId>,
        logs: Option<(u64, bool)>,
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
        request: crate::cluster::ControlRequest,
        reply: oneshot::Sender<io::Result<Vec<u8>>>,
    },
    PeerProfile {
        config: Box<cell_p2p::Config>,
        reply: oneshot::Sender<io::Result<()>>,
    },
}

#[derive(Clone)]
pub(crate) struct ExecutionHandle(std::sync::Weak<mpsc::SyncSender<Message>>);
impl ExecutionHandle {
    pub(crate) fn call(&self, request: crate::cluster::ControlRequest) -> io::Result<Vec<u8>> {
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
            .0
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
            Json(crate::error::BoundaryError::new(
                crate::error::Category::from_status(self.0.as_u16()),
                self.1,
            )),
        )
            .into_response()
    }
}
impl From<io::Error> for ApiError {
    fn from(error: io::Error) -> Self {
        let category = crate::error::Category::from_io(&error);
        Self(
            StatusCode::from_u16(category.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            error.to_string(),
        )
    }
}
impl From<StoreError> for ApiError {
    fn from(error: StoreError) -> Self {
        let error = crate::error::BoundaryError::from(error);
        Self(
            StatusCode::from_u16(error.code.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            error.error,
        )
    }
}

impl From<crate::runs::RunError> for ApiError {
    fn from(error: crate::runs::RunError) -> Self {
        match error {
            crate::runs::RunError::Store(error) => error.into(),
            crate::runs::RunError::Io(error) => error.into(),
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

/// Host-selected daemon configuration, separate from operator API requests.
#[derive(Default)]
pub struct DaemonOptions {
    /// Explicit protected host key outside the node state directory.
    pub secret_key_file: Option<PathBuf>,
    /// Trusted image-conversion bundle.
    pub guest_assets: Option<PathBuf>,
    /// Persisted node cache limit.
    pub cache_limit_bytes: Option<u64>,
    /// Node-selected bound on admitted image preparations.
    pub builder_concurrency: crate::preparation::BuilderConcurrency,
    /// Node-selected registry transport configuration.
    pub registry: cell_registry::RegistryOptions,
    /// Node-selected public-egress configuration.
    pub network: crate::egress::NetworkOptions,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        domain::{NamedCreation, ResourceLimits},
        store::Creation,
    };

    #[test]
    fn creation_retry_does_not_require_artifacts_to_still_exist()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("node");
        let paths = DriverPaths {
            cell: "/unused/cell".into(),
            firecracker: "/unused/firecracker".into(),
            jailer: "/unused/jailer".into(),
        };
        let mut worker =
            Worker::open(root.clone(), RuntimeMode::DiagnosticUnjailed, paths.clone())?;
        let mut images = ImageJobs::open(
            root.clone(),
            None,
            RuntimeMode::DiagnosticUnjailed,
            paths.clone(),
            crate::preparation::BuilderConcurrency::default(),
        )?;
        let mut management = crate::management::Jobs::open(
            &root,
            RuntimeMode::DiagnosticUnjailed,
            paths,
            None,
            crate::management::Recovery::Release,
        )?;
        let mut store = ControllerStore::open(&root.join("controller.db"))?;
        ArtifactCache::configure(&root, None)?;
        let mut pruner = Pruner::open(&root)?;
        let mut pulls = PullJobs::open(&root, Default::default())?;
        let request_id = RequestId::new();
        let spec = InstanceSpec {
            workspaces: Vec::new(),
            private_network: None,
            secret_environment: Default::default(),
            ledgers: Default::default(),
            children: None,
            restart: Default::default(),
            auto_remove: false,
            mounts: Vec::new(),
            egress: Default::default(),
            published_ports: Vec::new(),
            name: "retry".to_owned(),
            image: "a".repeat(64),
            argv: vec!["/echo".to_owned()],
            env: Default::default(),
            process: Default::default(),
            resources: ResourceLimits::default(),
        };
        let original = store.create(request_id, spec.clone())?;
        store.observe(
            original.instance.id,
            original.instance.attempt,
            ObservedState::Stopped { outcome: None },
        )?;
        store.request(
            original.instance.id,
            RequestId::new(),
            OperationKind::Remove,
        )?;
        store.observe(
            original.instance.id,
            original.instance.attempt,
            ObservedState::Removed,
        )?;
        let result = dispatch(
            Action::Create(
                CreateRequest {
                    worker: None,
                    request_id,
                    spec: spec.clone(),
                },
                None,
            ),
            &root,
            &mut worker,
            &mut store,
            &mut images,
            &mut pruner,
            &mut pulls,
            &mut management,
            None,
        )
        .map_err(|error| io::Error::other(error.1))?;
        let retry: Creation = serde_json::from_value(result)?;
        assert_eq!(retry.instance.id, original.instance.id);
        assert_eq!(retry.operation.id, original.operation.id);
        assert_eq!(retry.instance.observed, ObservedState::Removed);
        assert!(
            dispatch(
                Action::Create(
                    CreateRequest {
                        worker: None,
                        request_id: RequestId::new(),
                        spec
                    },
                    None
                ),
                &root,
                &mut worker,
                &mut store,
                &mut images,
                &mut pruner,
                &mut pulls,
                &mut management,
                None,
            )
            .is_err()
        );
        assert!(store.list()?.is_empty());
        assert!(fs::read_dir(root.join("attempts"))?.next().is_none());

        let request_id = RequestId::new();
        let run = RunSpec {
            template: None,
            workspaces: Vec::new(),
            private_network: None,
            secret_environment: Default::default(),
            ledgers: Default::default(),
            children: None,
            readiness: None,
            restart: Default::default(),
            auto_remove: false,
            mounts: Vec::new(),
            egress: Default::default(),
            published_ports: Vec::new(),
            name: "named-retry".to_owned(),
            image: "alias-no-longer-present".to_owned(),
            pull_policy: Default::default(),
            argv: Vec::new(),
            entrypoint: None,
            environment: Default::default(),
            working_directory: None,
            user: None,
            stop_signal: None,
            resources: ResourceLimits::default(),
        };
        let original = store.create_run(
            request_id,
            NamedCreation {
                run: run.clone(),
                manifest: cell_image::ContentDigest::read(b"manifest".as_slice())?,
            },
            InstanceSpec {
                workspaces: Vec::new(),
                private_network: None,
                secret_environment: Default::default(),
                ledgers: Default::default(),
                children: None,
                restart: Default::default(),
                auto_remove: false,
                mounts: Vec::new(),
                egress: Default::default(),
                published_ports: Vec::new(),
                name: run.name.clone(),
                image: "b".repeat(64),
                argv: vec!["/app".to_owned()],
                env: Default::default(),
                process: Default::default(),
                resources: run.resources.clone(),
            },
        )?;
        store.observe(
            original.instance.id,
            original.instance.attempt,
            ObservedState::Stopped { outcome: None },
        )?;
        store.request(
            original.instance.id,
            RequestId::new(),
            OperationKind::Remove,
        )?;
        store.observe(
            original.instance.id,
            original.instance.attempt,
            ObservedState::Removed,
        )?;
        // A live prune owns accounting, and neither the alias nor image exists.
        let _guard = ArtifactCache::open(&root).lock()?;
        let value = dispatch(
            Action::Run(RunRequest {
                worker: None,
                request_id,
                run: run.clone(),
            }),
            &root,
            &mut worker,
            &mut store,
            &mut images,
            &mut pruner,
            &mut pulls,
            &mut management,
            None,
        )
        .map_err(|error| io::Error::other(error.1))?;
        let retry: Creation = serde_json::from_value(value)?;
        assert_eq!(retry.instance.id, original.instance.id);
        assert_eq!(retry.operation.id, original.operation.id);
        assert_eq!(retry.instance.observed, ObservedState::Removed);
        let busy = dispatch(
            Action::Run(RunRequest {
                worker: None,
                request_id: RequestId::new(),
                run: run.clone(),
            }),
            &root,
            &mut worker,
            &mut store,
            &mut images,
            &mut pruner,
            &mut pulls,
            &mut management,
            None,
        );
        assert!(matches!(
            busy,
            Err(ApiError(StatusCode::SERVICE_UNAVAILABLE, _))
        ));
        let changed = RunSpec {
            template: None,
            restart: Default::default(),
            egress: Default::default(),
            published_ports: Vec::new(),
            image: "a different alias".to_owned(),
            ..run
        };
        let conflict = dispatch(
            Action::Run(RunRequest {
                worker: None,
                request_id,
                run: changed,
            }),
            &root,
            &mut worker,
            &mut store,
            &mut images,
            &mut pruner,
            &mut pulls,
            &mut management,
            None,
        );
        assert!(matches!(conflict, Err(ApiError(StatusCode::CONFLICT, _))));
        assert!(store.list()?.is_empty());
        Ok(())
    }
}
