//! Worker unavailability is an observation, never execution termination proof.

use crate::{
    domain::{AttemptId, NodeId, RequestId},
    restart::BootTime,
};
use serde::{Deserialize, Serialize};

/// Additional continuous offline time before replacing stateless capacity.
pub const GRACE_MILLIS: u64 = 30_000;

/// Current controller assessment of one worker's communication loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// Waiting beyond the ordinary heartbeat freshness window.
    Suspected,
    /// The grace period elapsed; execution may still exist on that worker.
    Unavailable,
}

/// A durable incident. A fresh online report closes it, without erasing old debt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Loss {
    /// Enrolled worker.
    pub node: NodeId,
    /// Unique communication-loss incident.
    pub incident: RequestId,
    /// Controller incarnation observing the grace period.
    pub controller_epoch: u64,
    /// Boot-relative grace deadline.
    pub deadline: BootTime,
    /// Communication assessment, independent of VMM ownership.
    pub phase: Phase,
}

/// Why an old replica remains retained while new capacity serves elsewhere.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Retirement {
    /// Original worker, whose execution still requires proof.
    pub node: NodeId,
    /// Communication-loss incident authorizing replacement.
    pub incident: RequestId,
}

/// Job uncertainty cannot be cleared by a stale pre-disconnection running fact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Uncertainty {
    /// Attempt whose outcome was not observed.
    pub attempt: AttemptId,
    /// Worker communication-loss incident.
    pub loss: Retirement,
}
