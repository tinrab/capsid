use capsid_core::{named_enum, units::SECOND_MS};
use serde::{Deserialize, Serialize};

use crate::{AttemptId, InstanceId, Name, NodeId, RequestId, VolumeId, time::UnixMillis};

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

// What goes with a worker that is forgotten.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ForgetPreview {
    pub node: NodeId,

    // The instances there, by name.
    pub instances: Vec<Name>,

    pub volumes: Vec<LostVolume>,

    pub ledgers: Vec<LostLedger>,

    pub shards: Vec<LostShards>,

    // How many contents of objects in buckets no other worker holds.
    pub blobs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LostVolume {
    pub name: Name,

    // When the newest backup that can fill it again was taken.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backed_up_at: Option<UnixMillis>,
}

// A ledger with shards that wouldn't have a majority of their replicas without
// the worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LostLedger {
    pub name: Name,

    // How many of its shards have their last replica there.
    pub lost: usize,

    // How many others may lose their newest entries.
    pub weakened: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LostShards {
    pub class: Name,

    // How many have their last replica there.
    pub lost: usize,

    // How many wouldn't have a majority of their replicas without it, and may
    // lose their newest commits.
    pub weakened: usize,
}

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
