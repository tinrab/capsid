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

// What a restored controller says of an instance that its worker no longer has.
pub const MISSING_AFTER_RESTORE: &str =
    "its worker had nothing of it when the cluster came back from an earlier state";

// And of an attempt that the worker made and ended since the state it has.
pub const UNKNOWN_AFTER_RESTORE: &str = "it ended after the state that the cluster came back from";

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
