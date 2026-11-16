use std::num::NonZeroU16;

use tokio::sync::oneshot;

use super::{CopyRequest, CreateRequest, InstanceRequest, RunRequest, secrets};
use crate::{
    autoscale::queue::Report,
    domain::{
        AttemptId, EgressGrantId, IdempotentRequest, JobRunId, NodeId, OperationId, OperationKind,
        PolicyReference, PreparationId, RequestId, TransferId, WorkspaceAttachmentId,
    },
    drain::DrainRequest,
    egress::{
        access::PutRequest,
        grants::{OperationFilter, Request},
    },
    guest::GuestCall,
    job::RetryRequest,
    job_group::SubmitRequest,
    ledger::{AppendRequest, SnapshotRequest},
    pool::ClaimRequest,
    preparation::ImportRequest,
    private_network::ConnectRequest,
    pruning::PruneRequest,
    pull::PullRequest,
    worker::admission::UploadAllocation,
    workload::{DeployRequest, RollbackRequest, ScaleRequest},
    workspace::{AttachRequest, DetachRequest, data::Source},
};

pub(crate) enum Action {
    Pool(PoolAction),

    Template(TemplateAction),

    Checkpoint(CheckpointAction),

    Workspace(WorkspaceAction),

    Group(GroupAction),

    Network(NetworkAction),

    Ledger(LedgerAction),

    Node(NodeAction),

    Secret(SecretAction),

    RegistryLogin(RegistryLoginAction),

    Egress(EgressAction),

    Instance(InstanceAction),

    Workload(WorkloadAction),

    Volume(VolumeAction),

    Image(ImageAction),
}

impl Action {
    // The instance an action reaches, and whether it changes its lifecycle.
    pub(crate) fn instance_access(&self) -> Option<(&str, bool)> {
        match self {
            Self::Instance(
                InstanceAction::Start { target, .. } | InstanceAction::Mutate { target, .. },
            ) => Some((target, true)),
            Self::Instance(
                InstanceAction::CopyEndpoint { target, .. }
                | InstanceAction::TcpAttach { target, .. },
            ) => Some((target, false)),
            Self::Workspace(WorkspaceAction::Attach { request, .. }) => {
                Some((&request.instance, true))
            }
            _ => None,
        }
    }

    pub(crate) fn admits_resources(&self) -> bool {
        matches!(
            self,
            Self::Instance(
                InstanceAction::ReserveUpload { .. }
                    | InstanceAction::Run { .. }
                    | InstanceAction::Create { .. }
                    | InstanceAction::Start { .. }
                    | InstanceAction::CopyEndpoint { .. }
            ) | Self::Template(TemplateAction::Create { .. })
                | Self::Group(GroupAction::Submit { .. })
                | Self::Workload(
                    WorkloadAction::Deploy { .. }
                        | WorkloadAction::Rollback { .. }
                        | WorkloadAction::Scale { .. }
                )
                | Self::Volume(VolumeAction::Create { .. })
                | Self::Checkpoint(CheckpointAction::Restore { .. })
        )
    }

    pub(crate) fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Pool(action) => action.request_id(),
            Self::Template(action) => action.request_id(),
            Self::Checkpoint(action) => action.request_id(),
            Self::Workspace(action) => action.request_id(),
            Self::Group(action) => action.request_id(),
            Self::Network(action) => action.request_id(),
            Self::Ledger(action) => action.request_id(),
            Self::Node(action) => action.request_id(),
            Self::Secret(action) => action.request_id(),
            Self::RegistryLogin(action) => action.request_id(),
            Self::Egress(action) => action.request_id(),
            Self::Instance(action) => action.request_id(),
            Self::Workload(action) => action.request_id(),
            Self::Volume(action) => action.request_id(),
            Self::Image(action) => action.request_id(),
        }
    }
}

pub(crate) enum PoolAction {
    Create {
        request: crate::pool::CreateRequest,
    },

    List,

    Get {
        target: String,
    },

    Change {
        target: String,

        request: crate::pool::ChangeRequest,
    },

    Claim {
        target: String,

        request: ClaimRequest,
    },

    ClaimStatus {
        target: String,
    },

    ClaimCancel {
        target: String,
    },

    Release {
        target: String,

        attempt: AttemptId,
    },
}

impl PoolAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Create { request } => Some(request.request_id),
            Self::Change { request, .. } => Some(request.request_id),
            Self::Claim { request, .. } => Some(request.request_id),
            _ => None,
        }
    }
}

pub(crate) enum TemplateAction {
    Create {
        request: crate::template::CreateRequest,
    },

    List,

    Get {
        target: String,
    },

    Remove {
        target: String,

        request: IdempotentRequest,
    },
}

impl TemplateAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Create { request } => Some(request.request_id),
            Self::Remove { request, .. } => Some(request.request_id),
            _ => None,
        }
    }
}

pub(crate) enum CheckpointAction {
    Create {
        request: crate::checkpoint::CreateRequest,
    },

    List,

    Get {
        target: String,
    },

    Restore {
        target: String,

        request: IdempotentRequest,
    },

    Remove {
        target: String,

        request: IdempotentRequest,
    },
}

impl CheckpointAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Create { request } => Some(request.request_id),
            Self::Restore { request, .. } => Some(request.request_id),
            Self::Remove { request, .. } => Some(request.request_id),
            _ => None,
        }
    }
}

pub(crate) enum WorkspaceAction {
    Data {
        source: Source,
    },

    DataCheck {
        source: Source,
    },

    Create {
        request: crate::workspace::CreateRequest,
    },

    List,

    Get {
        target: String,
    },

    Attach {
        target: String,

        request: AttachRequest,
    },

    Attachment {
        id: WorkspaceAttachmentId,
    },

    Detach {
        id: WorkspaceAttachmentId,

        request: DetachRequest,
    },

    Remove {
        target: String,

        request_id: RequestId,
    },
}

impl WorkspaceAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Create { request } => Some(request.request_id),
            Self::Attach { request, .. } => Some(request.request_id),
            Self::Detach { request, .. } => Some(request.request_id),
            Self::Remove { request_id, .. } => Some(*request_id),
            _ => None,
        }
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "Message::Api boxes the whole action, so variants share one allocation."
)]
pub(crate) enum GroupAction {
    Create {
        request: crate::job_group::CreateRequest,
    },

    List,

    Get {
        target: String,
    },

    Submit {
        target: String,

        request: SubmitRequest,
    },

    Cancel {
        target: String,

        request: IdempotentRequest,
    },

    Remove {
        target: String,

        request: IdempotentRequest,
    },
}

impl GroupAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Create { request } => Some(request.request_id),
            Self::Submit { request, .. } => Some(request.request_id),
            Self::Cancel { request, .. } => Some(request.request_id),
            Self::Remove { request, .. } => Some(request.request_id),
            _ => None,
        }
    }
}

pub(crate) enum NetworkAction {
    Connect {
        request: ConnectRequest,
    },

    Create {
        request: crate::private_network::CreateRequest,
    },

    List,

    Get {
        target: String,
    },

    Status {
        target: String,
    },

    Remove {
        target: String,

        request_id: RequestId,
    },
}

impl NetworkAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Create { request } => Some(request.request_id),
            Self::Remove { request_id, .. } => Some(*request_id),
            _ => None,
        }
    }
}

pub(crate) enum LedgerAction {
    Create {
        request: crate::ledger::CreateRequest,
    },

    List,

    Get {
        target: String,
    },

    Remove {
        target: String,

        request_id: RequestId,
    },

    Append {
        target: String,

        request: AppendRequest,
    },

    Read {
        target: String,

        query: crate::ledger::Query,
    },

    Guest {
        call: GuestCall,
    },

    Snapshot {
        target: String,

        request: SnapshotRequest,
    },
}

impl LedgerAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Create { request } => Some(request.request_id),
            Self::Remove { request_id, .. } => Some(*request_id),
            Self::Append { request, .. } => Some(request.request_id),
            Self::Snapshot { request, .. } => Some(request.request_id),
            _ => None,
        }
    }
}

pub(crate) enum NodeAction {
    Controllers,

    RemoveController {
        member: u64,
    },

    Get,

    Policies,

    Losses,

    Drain {
        node: NodeId,

        request: Option<DrainRequest>,
    },

    Resume {
        node: NodeId,

        request: IdempotentRequest,
    },
}

impl NodeAction {
    fn request_id(&self) -> Option<RequestId> {
        None
    }
}

pub(crate) enum SecretAction {
    Put { request: secrets::Put },

    List,

    Get { name: String },
}

impl SecretAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Put { request } => Some(request.request_id),
            _ => None,
        }
    }
}

pub(crate) enum RegistryLoginAction {
    Put { login: crate::store::RegistryLogin },

    List,

    Remove { registry: String },
}

impl RegistryLoginAction {
    fn request_id(&self) -> Option<RequestId> {
        None
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "Message::Api boxes the whole action, so variants share one allocation."
)]
pub(crate) enum EgressAction {
    Put {
        request: PutRequest,
    },

    Remove {
        request: crate::egress::access::RemoveRequest,
    },

    List {
        after: Option<String>,
    },

    Named {
        name: String,
    },

    Revision {
        reference: PolicyReference,
    },

    Grant {
        id: EgressGrantId,
    },

    Inspection {
        id: EgressGrantId,
    },

    Status {
        target: String,
    },

    Operations {
        id: EgressGrantId,

        filter: OperationFilter,

        after: Option<RequestId>,
    },

    Local {
        request: Box<Request>,
    },

    Revoke {
        id: EgressGrantId,

        request: IdempotentRequest,
    },
}

impl EgressAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Put { request } => Some(request.request_id),
            Self::Remove { request } => Some(request.request_id),
            Self::Revoke { request, .. } => Some(request.request_id),
            _ => None,
        }
    }
}

pub(crate) enum InstanceAction {
    ReserveUpload {
        bytes: u64,

        reply: oneshot::Sender<UploadAllocation>,
    },

    TcpAttach {
        target: String,

        port: NonZeroU16,
    },

    Run {
        request: RunRequest,
    },

    RunStatus {
        request_id: RequestId,
    },

    CancelRun {
        request_id: RequestId,
    },

    Create {
        request: CreateRequest,

        transfer: Option<TransferId>,
    },

    List,

    Get {
        target: String,
    },

    Operation {
        id: OperationId,
    },

    Attempts {
        target: String,

        attempt: Option<AttemptId>,
    },

    Start {
        target: String,

        request: InstanceRequest,
    },

    Mutate {
        target: String,

        request: InstanceRequest,

        kind: OperationKind,
    },

    CopyEndpoint {
        target: String,

        request: CopyRequest,
    },

    ManagementAccepted {
        attempt: AttemptId,
    },

    ManagementClose {
        attempt: AttemptId,
    },
}

impl InstanceAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Run { request } => Some(request.request_id),
            Self::CancelRun { request_id } => Some(*request_id),
            Self::Create { request, .. } => Some(request.request_id),
            Self::Start { request, .. } => Some(request.request_id),
            Self::Mutate { request, .. } => Some(request.request_id),
            Self::CopyEndpoint { request, .. } => Some(request.request_id),
            _ => None,
        }
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "Message::Api boxes the whole action, so variants share one allocation."
)]
pub(crate) enum WorkloadAction {
    Deploy {
        request: DeployRequest,
    },

    List,

    Get {
        target: String,
    },

    Revisions {
        target: String,
    },

    JobRuns {
        target: String,
    },

    JobRun {
        target: String,

        run: JobRunId,
    },

    JobRetry {
        target: String,

        request: RetryRequest,
    },

    Rollback {
        target: String,

        request: RollbackRequest,
    },

    Scale {
        target: String,

        request: ScaleRequest,
    },

    Autoscale {
        target: String,

        mutation: crate::autoscale::Mutation,
    },

    Queue {
        target: String,
    },

    QueueMutate {
        target: String,

        mutation: crate::autoscale::queue::Mutation,
    },

    QueueReport {
        target: String,

        report: Report,
    },

    Remove {
        target: String,

        request: IdempotentRequest,
    },
}

impl WorkloadAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Deploy { request } => Some(request.request_id),
            Self::JobRetry { request, .. } => Some(request.request_id),
            Self::Rollback { request, .. } => Some(request.request_id),
            Self::Scale { request, .. } => Some(request.request_id),
            Self::Autoscale { mutation, .. } => Some(mutation.request_id),
            Self::QueueMutate { mutation, .. } => Some(mutation.request_id),
            Self::Remove { request, .. } => Some(request.request_id),
            _ => None,
        }
    }
}

pub(crate) enum VolumeAction {
    Create {
        request: crate::volume::CreateRequest,
    },

    List,

    Get {
        target: String,
    },

    Remove {
        target: String,

        request_id: RequestId,
    },
}

impl VolumeAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Create { request } => Some(request.request_id),
            Self::Remove { request_id, .. } => Some(*request_id),
            _ => None,
        }
    }
}

pub(crate) enum ImageAction {
    Pull {
        request: PullRequest,
    },

    PullStatus {
        request_id: RequestId,
    },

    Prune {
        request: PruneRequest,
    },

    PruneStatus {
        request_id: RequestId,
    },

    Import {
        request: ImportRequest,

        transfer: Option<TransferId>,
    },

    List,

    Get {
        target: String,
    },

    Preparation {
        id: PreparationId,
    },
}

impl ImageAction {
    fn request_id(&self) -> Option<RequestId> {
        match self {
            Self::Pull { request } => Some(request.request_id),
            Self::Prune { request } => Some(request.request_id),
            Self::Import { request, .. } => Some(request.request_id),
            _ => None,
        }
    }
}
