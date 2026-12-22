use capsid_core::{named_enum, units::MIB};
pub use capsid_protocol::workspace::{Access, Quota};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, Instance, InstanceId, Name, ObservedState, ProjectId, RequestId, StartupStage,
    VolumeId, WorkloadId, WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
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

    Deleting { request: RequestId },

    Removed { request: RequestId },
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
        request: RequestId,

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MountState {
    Pending,

    Mounting,

    Mounted,

    Busy,

    Detached,

    Failed,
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
pub struct Inspection {
    pub runs: Vec<RequestId>,

    pub workloads: Vec<WorkloadId>,

    pub workspace: Workspace,

    pub attachments: Vec<Attachment>,
}
