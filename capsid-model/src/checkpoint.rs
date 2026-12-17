use capsid_core::{is_default, named_enum};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, CheckpointId, InstanceId, InstanceSpec, Name, NodeId, Operation, ProjectId,
    RequestId, RuntimeMode, access::Principal, placement::Rules,
};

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

    pub architecture: String,

    pub kernel: String,

    pub cpu_digest: ContentDigest,

    pub firecracker: Artifact,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub mode: RuntimeMode,

    pub version: u32,

    pub id: CheckpointId,

    pub project: ProjectId,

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
    // What a copy of the checkpoint takes.
    pub fn size_bytes(&self) -> u64 {
        [&self.memory, &self.machine_state, &self.private_disk]
            .iter()
            .fold(0, |total, file| total.saturating_add(file.size_bytes))
    }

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

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum StateKind {
        Creating = "creating",
        Captured = "captured",
        Ready = "ready",
        Restoring = "restoring",
        Failed = "failed",
        Deleting = "deleting",
        Deleted = "deleted",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Creating => StateKind::Creating,
            Self::Captured => StateKind::Captured,
            Self::Ready => StateKind::Ready,
            Self::Restoring { .. } => StateKind::Restoring,
            Self::Failed { .. } => StateKind::Failed,
            Self::Deleting => StateKind::Deleting,
            Self::Deleted => StateKind::Deleted,
        }
    }
}

impl State {
    pub fn busy(&self) -> bool {
        matches!(
            self,
            Self::Creating | Self::Captured | Self::Restoring { .. } | Self::Deleting
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    // Who asked for it; `None` for what the controller creates on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub last_error: Option<String>,

    pub id: CheckpointId,

    pub project: ProjectId,

    pub name: Option<String>,

    pub instance: InstanceId,

    // The worker that captured it and keeps its files; the instance may move
    // on and leave them there.
    pub holder: NodeId,

    pub source_attempt: AttemptId,

    pub create_request: RequestId,

    pub state: State,

    pub manifest: Option<Manifest>,

    pub restores: Vec<AttemptId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export: Option<Export>,

    // A durable sandbox's idle checkpoint, which may include volumes: it
    // restores only into its own instance before that instance runs again,
    // and is never forked, exported, or moved.
    #[serde(default, skip_serializing_if = "is_default")]
    pub in_place: bool,
}

// A copy of a worker's checkpoint on the controllers, from which any
// compatible worker can restore it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Export {
    Requested,

    Ready,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub instance: String,

    pub name: Option<String>,
}

// A new instance whose first attempt starts from the checkpoint; the source
// instance is left as it is.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkRequest {
    pub request_id: RequestId,

    // One fork for each name; all of them are placed, or none.
    pub names: Vec<Name>,

    // Where the forks may start; without rules of their own they start beside
    // their source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<Rules>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RestoreReply {
    pub checkpoint: Checkpoint,

    pub operation: Operation,
}

// Who reads a checkpoint from the worker that holds it: the workers of the
// attempts that restore it. Both ends find it in their route table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointRoute {
    pub checkpoint: CheckpointId,

    pub holder: NodeId,

    pub readers: Vec<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreSource {
    #[serde(default, skip_serializing_if = "is_default")]
    pub fork: bool,

    pub checkpoint: CheckpointId,

    pub source_attempt: AttemptId,
}
