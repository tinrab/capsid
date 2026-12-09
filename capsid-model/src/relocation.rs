use capsid_core::is_default;
use serde::{Deserialize, Serialize};

use crate::{
    BackupId, CheckpointId, InstanceId, NodeId, RelocationId, RequestId, VolumeId, WorkloadId,
    time::UnixMillis,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    // The source is pausing into a checkpoint.
    Checkpointing,

    // A sandbox that mounts volumes stops once a target worker has room for
    // the sandbox and its volumes.
    Stopping,

    // The stopped sandbox's volumes move to the target worker.
    MovingVolumes,

    // The replacement starts cold on the target with the moved volumes.
    Starting,

    // The replacement restores the checkpoint on another worker under the
    // source's name.
    Restoring,

    // The replacement failed; it is removed, and the source takes back its
    // name and restores from the checkpoint where it was.
    Reverting { reason: String },

    // The checkpoint and then the source are removed.
    Removing,

    Moved,

    Failed { reason: String },
}

impl State {
    pub fn finished(&self) -> bool {
        matches!(self, Self::Moved | Self::Failed { .. })
    }
}

// One volume that a sandbox mounts and that moves with it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
#[serde(deny_unknown_fields)]
pub struct Restored {
    pub backup: BackupId,

    pub taken_at: Option<UnixMillis>,
}

// Moves a standalone sandbox to another worker under the same name, and
// removes the source. A checkpoint of a sandbox without volumes restores as
// the replacement; a sandbox that mounts volumes stops, its volumes move,
// and the replacement starts cold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Relocation {
    pub id: RelocationId,

    pub request_id: RequestId,

    pub instance: InstanceId,

    pub name: String,

    // A service's replica moves by a revision whose mounts name the moved
    // volumes; the workload launches the replacement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload: Option<WorkloadId>,

    pub node: Option<NodeId>,

    // The drain that asked for the move, if any.
    pub drain: Option<RequestId>,

    pub checkpoint: Option<CheckpointId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volumes: Vec<VolumeMove>,

    // The replacement's creation request, so a retried step finds it.
    pub replacement_request: RequestId,

    pub replacement: Option<InstanceId>,

    pub state: State,

    pub blocked: Option<String>,
}
