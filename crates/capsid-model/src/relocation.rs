use capsid_core::is_default;
use serde::{Deserialize, Serialize};

use crate::{
    BackupId, CheckpointId, InstanceId, NodeId, RelocationId, RequestId, VolumeId, WorkloadId,
    time::UnixMillis,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MoveRequest {
    pub request_id: RequestId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,

    // Moves a replica even past its workload's disruption budget.
    #[serde(default, skip_serializing_if = "is_default")]
    pub force: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    // It looks for a worker with room, and nothing has stopped yet.
    Placing,

    // The worker it found gets the image ready, and the sandbox still runs.
    Preparing { node: NodeId },

    // The sandbox falls asleep in the checkpoint that takes its memory along.
    Sleeping,

    // A sandbox that can't keep its memory stops.
    Stopping,

    // Its checkpoint and its volumes are copied to the target worker.
    Copying,

    // It belongs to the target worker, which starts it.
    Landing,

    // It goes back to the worker it left, and runs there again if it ran.
    Returning { reason: String },

    Moved,

    Failed { reason: String },
}

impl State {
    // Whether the sandbox is where it was, for anybody to start or stop.
    pub fn undisturbed(&self) -> bool {
        matches!(self, Self::Placing | Self::Preparing { .. })
    }

    pub fn finished(&self) -> bool {
        matches!(self, Self::Moved | Self::Failed { .. })
    }
}

// One volume that a sandbox mounts and that moves with it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct VolumeMove {
    pub from: VolumeId,

    pub request_id: RequestId,

    pub to: Option<VolumeId>,

    // The backup a volume lost with its worker was restored from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored: Option<Restored>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Restored {
    pub backup: BackupId,

    pub taken_at: Option<UnixMillis>,
}

// Moves a sandbox to another worker. Once that has the image, the sandbox sleeps,
// unless it already does, its checkpoint and its volumes are copied, and the
// target worker takes over the instance and wakes it if it ran before. The
// worker it leaves keeps its files until it has landed. A sandbox that can't
// keep its memory stops instead, and starts afresh with its volumes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Relocation {
    pub id: RelocationId,

    pub request_id: RequestId,

    pub instance: InstanceId,

    pub name: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload: Option<WorkloadId>,

    pub from: NodeId,

    // The worker that the request named, or that was chosen since.
    pub node: Option<NodeId>,

    // The drain or the lost worker that the move is for, if any.
    pub cause: Option<RequestId>,

    // What its memory travels in.
    pub checkpoint: Option<CheckpointId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volumes: Vec<VolumeMove>,

    // The sandbox ran before the move or somebody called it since, so it runs
    // afterwards.
    pub wake: bool,

    // When the save was taken that the sandbox went on from, since its worker
    // was gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub saved_at: Option<UnixMillis>,

    pub state: State,

    pub blocked: Option<String>,
}
