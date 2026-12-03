use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{InstanceId, NodeId, RequestId};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MoveRequest {
    pub request_id: RequestId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    // The source is pausing into a checkpoint.
    Checkpointing,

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

// Moves a standalone sandbox to another worker: a checkpoint of the source
// restores as a replacement instance with the same name, and the source is
// removed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Relocation {
    pub id: Uuid,

    pub request_id: RequestId,

    pub instance: InstanceId,

    pub name: String,

    pub node: Option<NodeId>,

    // The drain that asked for the move, if any.
    pub drain: Option<RequestId>,

    pub checkpoint: Uuid,

    // The replacement's creation request, so a retried step finds it.
    pub replacement_request: RequestId,

    pub replacement: Option<InstanceId>,

    pub state: State,

    pub blocked: Option<String>,
}
