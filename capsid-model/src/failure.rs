use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, InstanceId, NodeId, RequestId, VolumeId,
    time::{BootTime, UnixMillis},
};

pub const GRACE_MS: u64 = 30_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Suspected,

    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Loss {
    pub node: NodeId,

    pub incident: RequestId,

    pub controller_epoch: u64,

    pub deadline: BootTime,

    pub phase: Phase,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Retirement {
    pub node: NodeId,

    pub incident: RequestId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Uncertainty {
    pub attempt: AttemptId,

    pub loss: Retirement,
}

pub const WORKER_LOST: &str = "worker lost: the operator declared its host gone";

// A worker the operator declared gone for good. Its executions count as
// terminated, its volumes as lost, and it never rejoins with this identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LostWorker {
    pub node: NodeId,

    pub request_id: RequestId,

    pub forgotten_at: UnixMillis,

    pub instances: Vec<InstanceId>,

    pub volumes: Vec<VolumeId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForgetRequest {
    pub request_id: RequestId,
}
