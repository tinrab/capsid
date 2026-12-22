use capsid_core::{named_enum, units::SECOND_MS};
use serde::{Deserialize, Serialize};

use crate::{AttemptId, InstanceId, NodeId, RequestId, VolumeId, time::UnixMillis};

pub const GRACE_MS: u64 = 30 * SECOND_MS;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Phase {
        Suspected = "suspected",
        Unavailable = "unavailable",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Loss {
    pub node: NodeId,

    pub incident: RequestId,

    pub controller_epoch: u64,

    // By the clock since boot of the leader whose epoch this is, which no
    // change of the time moves.
    pub deadline_boot_ms: u64,

    pub phase: Phase,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "FailureRetirement"))]
#[serde(deny_unknown_fields)]
pub struct Retirement {
    pub node: NodeId,

    pub incident: RequestId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Uncertainty {
    pub attempt: AttemptId,

    pub loss: Retirement,
}

pub const WORKER_LOST: &str = "worker lost: the operator declared its host gone";

// A worker the operator declared gone for good. Its executions count as
// terminated, its volumes as lost, and it never rejoins with this identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LostWorker {
    pub node: NodeId,

    pub request_id: RequestId,

    pub forgotten_at: UnixMillis,

    pub instances: Vec<InstanceId>,

    pub volumes: Vec<VolumeId>,
}
