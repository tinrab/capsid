use capsid_core::named_enum;
use serde::{Deserialize, Serialize};

use crate::{InstanceId, LedgerId, NodeId, RequestId, VolumeId, WorkloadId, time::UnixMillis};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DrainRequest {
    pub request_id: RequestId,

    pub timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Mode {
    Enabled,

    Draining { deadline: UnixMillis },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Policy {
    pub node: NodeId,

    pub request_id: RequestId,

    pub mode: Mode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Blocker {
    RemovingInstance {
        instance: InstanceId,
    },

    DirectInstance {
        instance: InstanceId,
    },

    // An instance that was created with a `node` rule for this worker.
    Pinned {
        instance: InstanceId,
    },

    // A standalone sandbox the drain moves to another worker.
    Moving {
        instance: InstanceId,
    },

    // A pool member that someone claimed, which may finish its lease.
    Lease {
        instance: InstanceId,
    },

    // A function's sandbox, which may finish the call that it runs.
    Call {
        instance: InstanceId,
    },

    Job {
        instance: InstanceId,

        active: bool,
    },

    Volume {
        volume: VolumeId,
    },

    // A volume the drain moves to another worker.
    MovingVolume {
        volume: VolumeId,
    },

    PendingRun {
        request: RequestId,
    },

    // A ledger whose replicas, or whose last replicas until its new
    // sequencer settles, include this worker.
    Ledger {
        ledger: LedgerId,

        name: String,

        reason: String,
    },

    // A replica the drain moves once its workload's disruption budget
    // allows.
    Budget {
        workload: WorkloadId,

        instance: InstanceId,

        reason: String,
    },

    Service {
        workload: WorkloadId,

        instance: InstanceId,

        progressing: bool,

        reason: String,
    },
}

impl Blocker {
    pub fn requires_operator(&self) -> bool {
        matches!(
            self,
            Self::DirectInstance { .. }
                | Self::Pinned { .. }
                | Self::Volume { .. }
                | Self::Service {
                    progressing: false,
                    ..
                }
                | Self::Job { active: false, .. }
        )
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Phase {
        Enabled = "enabled",
        Draining = "draining",
        Blocked = "blocked",
        DeadlineExceeded = "deadline_exceeded",
        Drained = "drained",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    pub node: NodeId,

    pub policy: Option<Policy>,

    pub submission: Option<RequestId>,

    pub phase: Phase,

    pub blockers: Vec<Blocker>,
}
