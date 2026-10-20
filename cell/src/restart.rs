//! Explicit instance restart policy and durable, boot-relative retry state.

use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::domain::{AttemptId, ObservedState, RequestId};

/// Capability for durable automatic restart with manual-stop fencing.
pub const VERSION: u32 = 1;
/// First delay following an application failure or policy-selected exit.
pub const INITIAL_DELAY_MS: u64 = 1_000;
/// Maximum delay between automatic restart attempts.
pub const MAX_DELAY_MS: u64 = 60_000;
/// Observed stable execution needed to reset exponential backoff.
pub const RESET_AFTER_MS: u64 = 60_000;

/// Reject conflicting lifecycle ownership before admitting any acquisition.
pub fn validate(policy: Policy, auto_remove: bool) -> std::io::Result<()> {
    if auto_remove && !policy.is_never() {
        return Err(std::io::Error::other(
            "automatic restart cannot be combined with automatic removal",
        ));
    }
    Ok(())
}

/// Immutable policy, separate from the mutable desired state of an attempt.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Policy {
    /// A terminal attempt remains stopped until an explicit start.
    #[default]
    Never,
    /// Retry confirmed application failures and startup failures, but not unknown outcomes.
    OnFailure,
    /// Retry exits and unknown outcomes after termination proof, until explicitly stopped.
    UnlessStopped,
}

impl Policy {
    /// Preserve the serialized shape of older ordinary run requests.
    pub fn is_never(&self) -> bool {
        *self == Self::Never
    }
}

impl fmt::Display for Policy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Never => "never",
            Self::OnFailure => "on-failure",
            Self::UnlessStopped => "unless-stopped",
        })
    }
}

impl FromStr for Policy {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "never" => Ok(Self::Never),
            "on-failure" => Ok(Self::OnFailure),
            "unless-stopped" => Ok(Self::UnlessStopped),
            _ => Err("restart policy requires never, on-failure, or unless-stopped"),
        }
    }
}

/// A durable deadline using the host boot's monotonic clock, unaffected by wall time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootTime {
    /// Linux host boot identity; timestamps from different boots cannot be compared.
    pub boot_id: String,
    /// Milliseconds since boot, including host suspend.
    pub millis: u64,
}

impl BootTime {
    /// Add a bounded delay to this boot-relative instant.
    pub fn after(&self, delay_ms: u64) -> Self {
        Self {
            boot_id: self.boot_id.clone(),
            millis: self.millis.saturating_add(delay_ms),
        }
    }

    /// Whether this instant has passed in the same boot.
    pub fn reached_by(&self, now: &Self) -> bool {
        self.boot_id == now.boot_id && self.millis <= now.millis
    }
}

/// One persisted retry decision. Child request IDs never change during recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    /// Attempt whose final observation caused the restart.
    pub attempt: AttemptId,
    /// Original trigger, retained when recovery must quiesce unknown execution.
    pub previous: ObservedState,
    /// Stop/quiesce identity for an uncertain execution.
    pub stop_request: RequestId,
    /// Stable identity for the next attempt's ordinary start operation.
    pub start_request: RequestId,
    /// Selected exponential delay, also used once when rebasing after a host reboot.
    pub delay_ms: u64,
    /// Earliest start time; actual termination and disk ownership remain prerequisites.
    pub not_before: BootTime,
}

/// Resource condition currently delaying a due retry; it does not allocate another attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Waiting {
    /// Old execution records must be collected before allocating another attempt.
    History,
    /// The old supervisor or VMM still owns execution or storage.
    Termination,
    /// A stopped-instance management guest still uses the disk.
    Management,
    /// Host reservations or disk headroom must become available.
    Capacity {
        /// Bounded node admission diagnostic.
        reason: String,
    },
}

/// Restart progress independent of application execution observation.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Phase {
    /// No automatic policy was selected.
    #[default]
    Disabled,
    /// Observe the current attempt and track a continuous running interval.
    Watching {
        /// First running observation in this boot; absent while startup is pending.
        running_since: Option<BootTime>,
    },
    /// One retry decision is durable and waiting for its deadline or fencing.
    Backoff {
        /// Immutable trigger and retry request identities.
        plan: Box<Plan>,
        /// Transient fencing or admission condition, separate from the retry deadline.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        waiting: Option<Waiting>,
    },
    /// An operator stop or instance removal suppresses automatic restart.
    Suspended,
    /// The policy accepts this known result without another attempt.
    Finished,
    /// Policy or retained-resource validation requires explicit operator action.
    Blocked {
        /// Reason no restart will be attempted automatically.
        reason: String,
    },
}

/// Mutable policy state stored atomically with instance lifecycle operations.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Control {
    /// Number of committed automatic starts, excluding manual starts.
    pub restarts: u64,
    /// Restarts since the last stable running interval or explicit start.
    pub consecutive: u32,
    /// Persisted manual intent, observation, or retry decision.
    pub phase: Phase,
}

impl Control {
    /// Initialize a new instance without interpreting an existing outcome.
    pub fn new(policy: Policy) -> Self {
        Self {
            phase: if policy.is_never() {
                Phase::Disabled
            } else {
                Phase::Watching {
                    running_since: None,
                }
            },
            ..Self::default()
        }
    }

    /// Legacy records omit all restart metadata.
    pub fn is_disabled(&self) -> bool {
        self == &Self::default()
    }
}

/// Bounded exponential delay; saturating counters cannot overflow the shift.
pub fn delay_ms(consecutive: u32) -> u64 {
    INITIAL_DELAY_MS
        .saturating_mul(1_u64 << consecutive.saturating_sub(1).min(16))
        .min(MAX_DELAY_MS)
}

/// Pure policy selection. Unknown outcome handling is deliberately policy-specific.
pub(crate) fn decision(policy: Policy, observed: &ObservedState) -> Decision {
    use cell_protocol::ExitOutcome;
    if policy == Policy::Never {
        return Decision::Keep;
    }
    match observed {
        ObservedState::Stopped {
            outcome: Some(ExitOutcome::Code(0)),
        } if policy == Policy::OnFailure => Decision::Finish,
        ObservedState::Stopped { outcome: Some(_) } | ObservedState::Failed { .. } => {
            Decision::Retry
        }
        ObservedState::Unknown { .. } | ObservedState::Stopped { outcome: None } => {
            if policy == Policy::UnlessStopped {
                Decision::Retry
            } else {
                Decision::BlockUnknown
            }
        }
        ObservedState::Pending { .. }
        | ObservedState::Running { .. }
        | ObservedState::Deleting
        | ObservedState::Removed => Decision::Keep,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Decision {
    Keep,
    Retry,
    Finish,
    BlockUnknown,
}

#[derive(Clone, Copy)]
pub(crate) enum Origin<'a> {
    Operator,
    Rollout,
    Job { previous: Option<&'a ObservedState> },
    Policy { previous: &'a ObservedState },
}

impl Origin<'_> {
    pub(crate) fn source(self) -> crate::domain::OperationSource {
        match self {
            Self::Operator => crate::domain::OperationSource::Operator,
            Self::Rollout => crate::domain::OperationSource::Rollout,
            Self::Job { .. } => crate::domain::OperationSource::Job,
            Self::Policy { .. } => crate::domain::OperationSource::Restart,
        }
    }
}

/// Admission precedes allocation. This combination proves no prior attempt
/// could have created a writable filesystem, so missing data is not substituted.
pub(crate) fn unallocated_admission(instance: &crate::domain::Instance) -> bool {
    instance.previous_attempt.is_none()
        && matches!(
            instance.observed,
            ObservedState::Failed {
                stage: crate::domain::StartupStage::Admission,
                ..
            }
        )
}

#[cfg(target_os = "linux")]
pub(crate) mod runtime;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_caps_and_survives_counter_saturation() {
        assert_eq!(
            (1..=8).map(delay_ms).collect::<Vec<_>>(),
            vec![1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000]
        );
        assert_eq!(delay_ms(u32::MAX), MAX_DELAY_MS);
    }

    #[test]
    fn uncertain_outcomes_require_the_policy_that_explicitly_allows_recovery() {
        let unknown = ObservedState::Unknown {
            reason: "lost worker".into(),
        };
        assert_eq!(
            decision(Policy::OnFailure, &unknown),
            Decision::BlockUnknown
        );
        assert_eq!(decision(Policy::UnlessStopped, &unknown), Decision::Retry);
        assert_eq!(decision(Policy::Never, &unknown), Decision::Keep);
        assert_eq!(
            decision(
                Policy::OnFailure,
                &ObservedState::Stopped {
                    outcome: Some(cell_protocol::ExitOutcome::Code(0))
                }
            ),
            Decision::Finish
        );
    }

    #[test]
    fn boot_relative_deadlines_never_compare_different_host_boots() {
        let now = BootTime {
            boot_id: "one".into(),
            millis: 1000,
        };
        let due = now.after(1000);
        assert!(!due.reached_by(&now));
        assert!(due.reached_by(&now.after(1000)));
        assert!(!due.reached_by(&BootTime {
            boot_id: "two".into(),
            millis: 9999
        }));
    }
}
