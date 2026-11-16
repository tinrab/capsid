use serde::{Deserialize, Serialize};

use crate::{
    domain::{AttemptId, NodeId, RequestId},
    restart::BootTime,
};

pub const GRACE_MILLIS: u64 = 30_000;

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
