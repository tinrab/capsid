//! Controller-owned node scheduling policy and observable drain progress.

use crate::domain::{InstanceId, NodeId, RequestId, VolumeId, WorkloadId};
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Result};

/// One replayable operator request. A deadline never authorizes discarding data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DrainRequest {
    /// Stable identity after a lost reply.
    pub request_id: RequestId,
    /// Time allowed for convergence before reporting an exceeded deadline.
    pub timeout_seconds: u32,
}

/// Re-enable future placement without undoing accepted replacement work.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumeRequest {
    /// Stable identity after a lost reply.
    pub request_id: RequestId,
}

/// Durable desired scheduling state, separate from worker connectivity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Mode {
    /// New work may be placed here.
    Enabled,
    /// New placements are refused until an explicit resume.
    Draining {
        /// Absolute controller deadline in Unix milliseconds.
        deadline_ms: u64,
    },
}

/// Current operator selection. Receipts cannot restore superseded selections.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Policy {
    /// Enrolled worker identity.
    pub node: NodeId,
    /// Mutation that selected this policy.
    pub request_id: RequestId,
    /// Current placement intent.
    pub mode: Mode,
}

/// Ownership of a service replacement initiated by one drain request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Migration {
    /// Node being evacuated.
    pub node: NodeId,
    /// Drain request that authorized this replacement.
    pub request_id: RequestId,
}

/// Why execution or data still belongs to a draining node.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Blocker {
    /// Removal is already accepted and still requires worker proof.
    RemovingInstance {
        /// Retained execution environment.
        instance: InstanceId,
    },
    /// Explicit instances are retained for operator action, including stopped ones.
    DirectInstance {
        /// Retained execution environment.
        instance: InstanceId,
    },
    /// Finite work is not silently rerun or discarded.
    Job {
        /// Job execution environment.
        instance: InstanceId,
        /// The accepted finite run can still converge under its existing policy.
        active: bool,
    },
    /// Local block data cannot be moved by scheduling.
    Volume {
        /// Retained storage identity.
        volume: VolumeId,
    },
    /// A previously accepted explicit acquisition remains assigned here.
    PendingRun {
        /// Original acquisition request.
        request: RequestId,
    },
    /// A service is being replaced, or requires operator action.
    Service {
        /// Declaration identity.
        workload: WorkloadId,
        /// Execution still owned by this node.
        instance: InstanceId,
        /// Whether ordinary reconciliation may still make progress.
        progressing: bool,
        /// Bounded diagnostic from placement or rollout.
        reason: String,
    },
}

impl Blocker {
    pub(crate) fn requires_operator(&self) -> bool {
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

/// Derived progress. Completion requires retained execution and data to be gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// Placement is enabled.
    Enabled,
    /// Work is converging or finite jobs are finishing.
    Draining,
    /// Retained state needs operator action.
    Blocked,
    /// The declared deadline elapsed. Placement remains disabled.
    DeadlineExceeded,
    /// All retained ownership is gone. Placement remains disabled.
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

/// Current policy plus evidence of work that prevents drain completion.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    /// Enrolled worker identity.
    pub node: NodeId,
    /// Absent before the first operator scheduling mutation.
    pub policy: Option<Policy>,
    /// Request being replayed, when this is a mutation response.
    pub submission: Option<RequestId>,
    /// Current progress, recomputed from controller-owned state.
    pub phase: Phase,
    /// Retained ownership, including stopped instances and unmounted volumes.
    pub blockers: Vec<Blocker>,
}
