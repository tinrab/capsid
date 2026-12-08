use std::fmt::{Display, Formatter, Result};

use serde::{Deserialize, Serialize};

use crate::{InstanceId, NodeId, RequestId, VolumeId, WorkloadId, time::UnixMillis};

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

    // A standalone sandbox the drain moves to another worker.
    Moving {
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
                | Self::Volume { .. }
                | Self::Service {
                    progressing: false,
                    ..
                }
                | Self::Job { active: false, .. }
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Enabled,

    Draining,

    Blocked,

    DeadlineExceeded,

    Drained,
}

impl Display for Phase {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.write_str(match self {
            Self::Enabled => "enabled",
            Self::Draining => "draining",
            Self::Blocked => "blocked",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::Drained => "drained",
        })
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
