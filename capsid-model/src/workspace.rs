use capsid_core::{named_enum, units::MIB};
use capsid_protocol::workspace::validate_target;
pub use capsid_protocol::workspace::{Access, Quota};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, Instance, InstanceId, Name, ObservedState, ProjectId, RequestId, StartupStage,
    Validate, VolumeId, WorkloadId, WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
    error::Result,
};

pub fn client_ready(instance: &Instance) -> bool {
    matches!(
        instance.observed,
        ObservedState::Running { .. }
            | ObservedState::Pending {
                stage: StartupStage::Workspaces,
                ..
            }
    )
}

pub const STORAGE_TARGET: &str = "/storage";

pub const MAX_NEW_REQUESTS: u64 = 4096;

pub const MAX_REQUESTS: u64 = 3 * MAX_NEW_REQUESTS;

pub const METADATA_BYTES: u64 = 4 * MIB;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub name: Name,

    pub storage: String,

    pub quota: Quota,
}

impl Validate for CreateRequest {
    fn validate(&self) -> Result<()> {
        Ok(self.quota.validate()?)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AttachRequest {
    pub request_id: RequestId,

    pub instance: String,

    pub expected_attempt: AttemptId,

    pub target: String,

    pub access: Access,
}

impl Validate for AttachRequest {
    fn validate(&self) -> Result<()> {
        Ok(validate_target(&self.target)?)
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum DetachMode {
        Graceful = "graceful",
        Revoke = "revoke",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DetachRequest {
    pub request_id: RequestId,

    pub mode: DetachMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Creating,

    Ready,

    Deleting { request_id: RequestId },

    Removed { request_id: RequestId },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum StateKind {
        Creating = "creating",
        Ready = "ready",
        Deleting = "deleting",
        Removed = "removed",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Creating => StateKind::Creating,
            Self::Ready => StateKind::Ready,
            Self::Deleting { .. } => StateKind::Deleting,
            Self::Removed { .. } => StateKind::Removed,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Workspace {
    pub id: WorkspaceId,

    pub project: ProjectId,

    pub creation_request: RequestId,

    pub name: Name,

    pub storage: InstanceId,

    pub volume: VolumeId,

    pub uid: u32,

    pub quota: Quota,

    pub state: State,

    pub blocked: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Intent {
    Attached,

    Detached {
        request_id: RequestId,

        mode: DetachMode,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Grant {
    Reserved,

    Granting { storage_attempt: AttemptId },

    Active { storage_attempt: AttemptId },

    Revoking { storage_attempt: AttemptId },

    Revoked,
}

impl Grant {
    // The storage execution that has the grant or may have it.
    pub fn storage_attempt(self) -> Option<AttemptId> {
        match self {
            Self::Granting { storage_attempt }
            | Self::Active { storage_attempt }
            | Self::Revoking { storage_attempt } => Some(storage_attempt),
            Self::Reserved | Self::Revoked => None,
        }
    }

    // What the grant becomes when it has to end: the storage confirms the end
    // of one it may have.
    #[must_use]
    pub fn revoke(self) -> Self {
        match self {
            Self::Granting { storage_attempt } | Self::Active { storage_attempt } => {
                Self::Revoking { storage_attempt }
            }
            Self::Reserved => Self::Revoked,
            Self::Revoking { .. } | Self::Revoked => self,
        }
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum MountState {
        Pending = "pending",
        Mounting = "mounting",
        Mounted = "mounted",
        Busy = "busy",
        Detached = "detached",
        Failed = "failed",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Execution {
    pub id: WorkspaceGrantId,

    pub generation: u64,

    pub attempt: AttemptId,

    pub grant: Grant,

    pub mount: MountState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Attachment {
    pub id: WorkspaceAttachmentId,

    pub creation_request: RequestId,

    pub workspace: WorkspaceId,

    pub instance: InstanceId,

    pub creation_attempt: AttemptId,

    pub target: String,

    pub access: Access,

    pub intent: Intent,

    pub execution: Execution,

    pub blocked: Option<String>,
}

impl Attachment {
    pub fn protects_files(&self) -> bool {
        self.intent == Intent::Attached
            || self.execution.grant != Grant::Revoked
            || self.execution.mount != MountState::Detached
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub runs: Vec<RequestId>,

    pub workloads: Vec<WorkloadId>,

    pub workspace: Workspace,

    pub attachments: Vec<Attachment>,
}
