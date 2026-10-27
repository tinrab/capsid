//! Application queue reports and cooperative worker retirement.
//!
//! The reporter owns task dispatch. Before acknowledging idle it must stop dispatch
//! to the selected attempt and finish all work already held there. Cancellation
//! releases that barrier only for an attempt still eligible to receive work.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{domain::RequestId, restart::BootTime, workload::PublicationTarget};

/// One registration, frozen to a workload's policy generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Authority {
    /// Application coordinator identity.
    pub reporter: Uuid,
    /// Controller-created registration identity, changed on replacement.
    pub epoch: Uuid,
    /// Policy generation under which this reporter was registered.
    pub policy_generation: u64,
}

/// Current work held by one exact execution attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Activity {
    /// Immutable revision, instance, and attempt identities.
    pub target: PublicationTarget,
    /// Tasks claimed by this attempt and not yet completed or returned.
    pub active: u32,
}

/// A complete application queue observation. Counts never include the same task twice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    /// Current registered reporter authority.
    pub authority: Authority,
    /// Strictly increasing sequence within this registration.
    pub sequence: u64,
    /// Tasks waiting to be claimed.
    pub queued: u64,
    /// Total tasks held by current worker attempts.
    pub active: u64,
    /// Age of the oldest waiting task, absent exactly when the queue is empty.
    pub oldest_waiting_ms: Option<u64>,
    /// Complete worker set, including workers with no active tasks.
    pub workers: Vec<Activity>,
}

/// A report timestamped by the controller, never by an application clock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    /// Original report, retained to identify duplicate and conflicting retries.
    pub report: Report,
    /// First acceptance time. A duplicate cannot extend freshness.
    pub received_at: BootTime,
    /// Daemon observation owner that accepted the report.
    pub observer: Uuid,
}

/// Durable progress of one worker's retirement handshake.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Phase {
    /// Stop new claims and acknowledge only after all held work completes.
    Quiescing {
        /// Deadline after which the controller requests cancellation.
        deadline: BootTime,
    },
    /// The reporter guarantees this attempt is idle and cannot claim work.
    Idle,
    /// Keep the barrier until the reporter acknowledges cancellation.
    Cancelling {
        /// Why retirement no longer owns this attempt.
        reason: String,
    },
    /// Cancellation has been acknowledged. The operation cannot retire a worker.
    Cancelled,
    /// Desired count was committed for this exact worker; termination is pending.
    Retiring {
        /// Accepted count-change identity.
        decision: RequestId,
    },
    /// The selected worker no longer owns a live execution.
    Completed,
}
impl Phase {
    /// Whether a new retirement or reporter replacement may begin.
    pub fn terminal(&self) -> bool {
        matches!(self, Self::Cancelled | Self::Completed)
    }
}

/// One attempt selected for retirement under explicit ownership generations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retirement {
    /// Stable identity across retries and daemon recovery.
    pub id: RequestId,
    /// Exact attempt that must acknowledge and then be retired.
    pub target: PublicationTarget,
    /// Policy generation at selection.
    pub policy_generation: u64,
    /// Workload generation at selection.
    pub workload_generation: u64,
    /// Reporter that owns the claim barrier, including after supersession.
    pub authority: Authority,
    /// Last durable handshake state.
    pub phase: Phase,
}

/// Bounded queue state, retained independently of policy removal for cancellation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct State {
    /// Current authority, absent before registration or after revocation.
    pub authority: Option<Authority>,
    /// Last accepted report. Unavailable observations never become a fresh zero.
    pub observation: Option<Observation>,
    /// Most recent retirement, retained through cancellation and cleanup.
    pub retirement: Option<Retirement>,
}

/// Idempotent reporter and worker-control operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mutation {
    /// Shared controller request namespace, frozen to the original workload.
    pub request_id: RequestId,
    /// Requested registration or handshake transition.
    pub operation: Operation,
}

/// Explicit management operations; heartbeat reports use their own sequence instead.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    /// Register the first reporter. Existing authority requires explicit replacement.
    Register {
        /// Coordinator identity.
        reporter: Uuid,
    },
    /// Replace a registration using its exact prior authority.
    Replace {
        /// Registration that the operator intends to replace.
        expected: Authority,
        /// New coordinator identity.
        reporter: Uuid,
    },
    /// Revoke an exact registration after outstanding barriers are resolved.
    Revoke {
        /// Registration that the operator intends to revoke.
        expected: Authority,
    },
    /// Confirm that this retirement's attempt is idle and cannot claim work.
    AcknowledgeIdle {
        /// Reporter holding the claim barrier.
        authority: Authority,
        /// Selected operation identity.
        retirement: RequestId,
        /// Exact selected worker attempt.
        target: PublicationTarget,
    },
    /// Request cancellation without releasing the worker's claim barrier yet.
    Cancel {
        /// Operation to cancel.
        retirement: RequestId,
    },
    /// Confirm cancellation and release the barrier for eligible attempts only.
    AcknowledgeCancellation {
        /// Original reporter, even if the policy generation was superseded.
        authority: Authority,
        /// Operation whose cancellation is acknowledged.
        retirement: RequestId,
        /// Exact selected worker attempt.
        target: PublicationTarget,
    },
}
