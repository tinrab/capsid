//! Durable queues of ordinary finite jobs sharing an execution budget.

use std::io;
use std::num::NonZeroU16;

use serde::{Deserialize, Serialize};

use crate::domain::{AttemptId, InstanceId, JobGroupId, NodeId, RequestId, WorkloadId};

/// Group management and controller-owned admission capability.
pub const VERSION: u32 = 1;
/// Bound retained groups, including removed identities and their replay receipts.
pub const MAX_GROUPS: usize = 128;
/// Bound retained membership and output references per group.
pub const MAX_MEMBERS: usize = 128;
/// Bound simultaneous application attempts per group, independently of worker capacity.
pub const MAX_CONCURRENCY: u16 = 16;
/// Bound accepted group mutations while preserving all earlier receipts.
pub const MAX_REQUESTS: usize = 8192;
/// Bound retained runs and explicit retry receipts for each member.
pub const MAX_RETAINED_RUNS: usize = 32;
/// Bound ordinary member receipts, including one initial submission and removal.
pub const MAX_MEMBER_REQUESTS: usize = MAX_RETAINED_RUNS + 1;
/// Maximum new slot reservations during one controller reconciliation pass.
pub(crate) const DISPATCH_BUDGET: usize = 8;

/// Immutable group configuration. Membership is submitted separately.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Operator name, independent of the group's immutable identity.
    pub name: String,
    /// Maximum admitted or possibly live application attempts.
    pub concurrency: NonZeroU16,
}

impl Spec {
    /// Validate operator input before persistence or launch side effects.
    pub fn validate(&self) -> io::Result<()> {
        crate::domain::validate_instance_name(&self.name)?;
        if self.concurrency.get() > MAX_CONCURRENCY {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "group concurrency must be 1..16",
            ));
        }
        Ok(())
    }
}

/// Replayable group creation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    /// Stable request identity across lost replies.
    pub request_id: RequestId,
    /// Immutable accepted configuration.
    pub spec: Spec,
}

/// Submission creates one new ordinary job and its membership atomically.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitRequest {
    /// Stable submission and ordinary deployment identity.
    pub request_id: RequestId,
    /// An ordinary single-replica finite-job definition.
    pub spec: crate::workload::Spec,
}

/// Replayable cancellation or removal.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MutationRequest {
    /// Stable request identity across lost replies and later name reuse.
    pub request_id: RequestId,
}

/// Durable group intent, independent of members' execution observations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// Accept members and dispatch eligible work.
    Active,
    /// Refuse new work and await confirmed termination of active members.
    Cancelling,
    /// Every cancellation has converged; results and private files remain.
    Cancelled,
    /// Member teardown is pending; the name remains owned.
    Removing,
    /// Member teardown finished and the name was released. Receipts remain.
    Removed,
}

/// Controller-owned configuration and scheduling history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Group {
    /// Immutable group identity.
    pub id: JobGroupId,
    /// Accepted operator configuration.
    pub spec: Spec,
    /// Durable cancellation or removal intent.
    pub state: State,
    /// Last dispatch ordinal, used for fair selection across groups.
    pub(crate) last_dispatch: u64,
}

/// Aggregate outcome of the currently selected member runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Progress {
    /// Work remains queued or active.
    Pending,
    /// Execution may remain live on an unavailable worker.
    Unknown,
    /// Every accepted member completed successfully.
    Succeeded,
    /// All members are terminal and at least one failed.
    Failed,
    /// Accepted cancellation has converged.
    Cancelled,
    /// Member cleanup has completed.
    Removed,
}

/// One stable membership with ordinary job identities and current progress.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Member {
    /// Membership identity is its unique ordinary workload identity.
    pub workload: WorkloadId,
    /// Accepted job name.
    pub name: String,
    /// Original submission receipt.
    pub submission: RequestId,
    /// Durable ordering among eligible jobs.
    pub queue_order: u64,
    /// Whether this member owns one group execution slot.
    pub admitted: bool,
    /// Current finite run, including result and uncertainty details.
    pub run: crate::job::Run,
    /// Retained execution environment, if creation was accepted.
    pub instance: Option<InstanceId>,
    /// Current application boot, if allocated.
    pub attempt: Option<AttemptId>,
    /// Enrolled execution worker; absent for controller-local execution.
    pub worker: Option<NodeId>,
    /// Whether ordinary workload cleanup has finished.
    pub removed: bool,
    /// Current admission, acquisition, placement, or retry diagnostic.
    pub blocked: Option<String>,
}

/// Group inspection never hides a member's ordinary job outcome.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    /// Durable operator intent.
    pub group: Group,
    /// Aggregate progress for wait and CLI exit behavior.
    pub progress: Progress,
    /// Reserved or possibly live application attempts.
    pub occupied: usize,
    /// Eligible or delayed jobs without a reservation.
    pub queued: usize,
    /// Stable member identities and current individual results.
    pub members: Vec<Member>,
}

#[cfg(target_os = "linux")]
pub(crate) mod runtime;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrency_limit_is_reported_as_invalid_input() -> Result<(), Box<dyn std::error::Error>> {
        let mut spec = Spec {
            name: "batch".into(),
            concurrency: MAX_CONCURRENCY.try_into()?,
        };
        spec.validate()?;
        spec.concurrency = (MAX_CONCURRENCY + 1).try_into()?;
        let error = spec
            .validate()
            .err()
            .ok_or("accepted excessive concurrency")?;
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(
            serde_json::from_value::<Spec>(serde_json::json!({"name":"batch", "concurrency":0}))
                .is_err()
        );
        Ok(())
    }
}
