use cell_protocol::ContentDigest;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{AttemptId, InstanceId, InstanceSpec, Operation, RequestId, RuntimeMode};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    pub size_bytes: u64,

    pub digest: ContentDigest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Compatibility {
    pub uid: u32,

    pub machine: String,

    pub architecture: String,

    pub kernel: String,

    pub cpu_digest: ContentDigest,

    pub firecracker: Artifact,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub mode: RuntimeMode,

    pub version: u32,

    pub id: Uuid,

    pub instance: InstanceId,

    pub source_attempt: AttemptId,

    pub spec: InstanceSpec,

    pub compatibility: Compatibility,

    pub memory: Artifact,

    pub machine_state: Artifact,

    pub private_disk: Artifact,

    pub kernel: Artifact,

    pub runtime: Artifact,

    pub application: Artifact,
}

impl Manifest {
    pub fn stored_bytes(&self) -> u64 {
        self.memory
            .size_bytes
            .saturating_add(self.machine_state.size_bytes)
            .saturating_add(self.private_disk.size_bytes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Creating,

    Captured,

    Ready,

    Restoring {
        request_id: RequestId,

        attempt: AttemptId,
    },

    Failed {
        error: String,

        source_running: bool,
    },

    Deleting,

    Deleted,
}

impl State {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Creating => "creating",
            Self::Captured => "captured",
            Self::Ready => "ready",
            Self::Restoring { .. } => "restoring",
            Self::Failed { .. } => "failed",
            Self::Deleting => "deleting",
            Self::Deleted => "deleted",
        }
    }

    pub fn busy(&self) -> bool {
        matches!(
            self,
            Self::Creating | Self::Captured | Self::Restoring { .. } | Self::Deleting
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    pub last_error: Option<String>,

    pub id: Uuid,

    pub name: Option<String>,

    pub instance: InstanceId,

    pub source_attempt: AttemptId,

    pub create_request: RequestId,

    pub state: State,

    pub manifest: Option<Manifest>,

    pub restores: Vec<AttemptId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub instance: String,

    pub name: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RestoreReply {
    pub checkpoint: Checkpoint,

    pub operation: Operation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreSource {
    pub checkpoint: Uuid,

    pub source_attempt: AttemptId,
}
