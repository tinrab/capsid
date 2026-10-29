//! Finite execution, bounded known-failure retries, and explicit uncertain reruns.

use crate::{
    domain::{AttemptId, JobRunId, ObservedState, OperationId, RequestId, RevisionId, WorkloadId},
    restart::BootTime,
};
use serde::{Deserialize, Serialize};

/// Capability for finite jobs and independently replayable run results.
pub const VERSION: u32 = 3;
/// Capability for worker-placed finite jobs with retained attempt completions.
pub const REMOTE_VERSION: u32 = 1;

/// Automatic retry policy for a finite run; uncertainty never selects a retry.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RetryPolicy {
    /// One execution, without automatic retries.
    #[default]
    Never,
    /// Retry known failures up to the budget, excluding terminal startup rejections.
    OnFailure,
}

/// Immutable finite-run settings, separate from service restarts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    /// Known-failure retry selection.
    pub retry: RetryPolicy,
    /// Total attempts in one operator-requested run, including its first.
    pub max_attempts: u16,
    /// Initial exponential retry delay, capped at sixty seconds.
    pub backoff_ms: u64,
    /// Optional boot/execution deadline, excluding admission and preparation waits.
    pub timeout_ms: Option<u64>,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            retry: RetryPolicy::Never,
            max_attempts: 1,
            backoff_ms: 1000,
            timeout_ms: None,
        }
    }
}
impl Settings {
    /// Validate bounded policy before acquisition or durable declaration creation.
    pub fn validate(&self) -> std::io::Result<()> {
        if !(1..=16).contains(&self.max_attempts)
            || !(100..=60000).contains(&self.backoff_ms)
            || self
                .timeout_ms
                .is_some_and(|timeout| !(100..=86_400_000).contains(&timeout))
            || self.retry == RetryPolicy::Never && self.max_attempts != 1
        {
            return Err(std::io::Error::other(
                "job max_attempts must be 1..16, backoff_ms 100..60000, timeout_ms 100..86400000; retry='never' requires one attempt",
            ));
        }
        Ok(())
    }
    /// Retry a known failure without resetting the budget after a successful interval.
    pub fn permits_retry(&self, result: &Outcome, attempts: u16) -> bool {
        self.retry == RetryPolicy::OnFailure
            && attempts < self.max_attempts
            && result.failed()
            && !matches!(result, Outcome::Failed {code: Some(code), ..} if code.is_terminal_startup_rejection())
    }
    /// Bounded exponential delay after the given completed attempt count.
    pub fn delay_ms(&self, attempts: u16) -> u64 {
        self.backoff_ms
            .saturating_mul(1u64 << attempts.saturating_sub(1).min(16))
            .min(60000)
    }
}

/// Terminal known result; an uncertain execution is a separate run state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Outcome {
    /// Actual application exit, including a terminating signal.
    Exited {
        /// Attempt that produced this result.
        attempt: AttemptId,
        /// Observed exit result.
        outcome: cell_protocol::ExitOutcome,
    },
    /// Application creation or image acquisition failed.
    Failed {
        /// Absent if no instance was created.
        attempt: Option<AttemptId>,
        /// Original bounded diagnostic.
        reason: String,
        /// Classified startup or boundary failure, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<crate::error::Category>,
    },
    /// An attempt's deadline elapsed; execution termination has been confirmed.
    TimedOut {
        /// Stopped attempt.
        attempt: AttemptId,
        /// Actual observation after stopping.
        observed: ObservedState,
    },
    /// An explicit stop or removal suppressed further attempts.
    Cancelled {
        /// Last attempt, if execution had been created.
        attempt: Option<AttemptId>,
    },
}
impl Outcome {
    /// Whether explicit on-failure policy may select this known result.
    pub fn failed(&self) -> bool {
        !matches!(
            self,
            Self::Exited {
                outcome: cell_protocol::ExitOutcome::Code(0),
                ..
            } | Self::Cancelled { .. }
        )
    }
}

/// Translate only authoritative known observations; uncertainty remains separate.
pub(crate) fn known(instance: &crate::domain::Instance) -> Option<Outcome> {
    match &instance.observed {
        ObservedState::Stopped {
            outcome: Some(outcome),
        } => Some(Outcome::Exited {
            attempt: instance.attempt,
            outcome: *outcome,
        }),
        ObservedState::Failed {
            reason,
            stage,
            code,
        } => Some(Outcome::Failed {
            code: *code,
            attempt: Some(instance.attempt),
            reason: format!("{stage:?}: {reason}").chars().take(8192).collect(),
        }),
        _ => None,
    }
}

/// Idempotent stop/start plan for one new attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetryPlan {
    /// Attempt whose ownership must end before replacement.
    pub attempt: AttemptId,
    /// Preserve uncertainty in attempt history after an acknowledged rerun.
    pub previous: ObservedState,
    /// Existing operation at acceptance, so an old manual stop does not cancel new intent.
    pub accepted_operation: OperationId,
    /// Stable stop child.
    pub stop: RequestId,
    /// Stable start child.
    pub start: RequestId,
    /// Selected delay, also used on host-reboot rebasing.
    pub delay_ms: u64,
    /// Earliest execution time, excluding further fencing and capacity waits.
    pub not_before: BootTime,
}

/// Finite lifecycle independent of the instance's current observed state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum State {
    /// Initial image acquisition or instance creation is pending.
    Pending,
    /// An accepted attempt is waiting for worker admission or preparation.
    Preparing {
        /// Reserved attempt; its execution budget has not been consumed.
        attempt: AttemptId,
    },
    /// Observe the same attempt; successful completion never schedules another.
    Watching {
        /// Actual boot being observed.
        attempt: AttemptId,
        /// First observation past worker preparation, anchoring the execution budget.
        started: BootTime,
    },
    /// Preserve uncertain execution without launching anything new.
    Unknown {
        /// Uncertain boot.
        attempt: AttemptId,
        /// Last diagnostic.
        reason: String,
        /// Original deadline anchor for observation recovery.
        started: BootTime,
    },
    /// Stop an expired or explicitly cancelled attempt before recording its result.
    Stopping {
        /// Attempt being stopped.
        attempt: AttemptId,
        /// Stable stop child.
        stop: RequestId,
        /// Whether the controller's deadline triggered this stop.
        timed_out: bool,
    },
    /// Retry authorized by a known-failure policy or an explicit operator request.
    Retrying {
        /// Durable child identities and ownership precondition.
        plan: Box<RetryPlan>,
        /// Current fencing or capacity condition.
        blocked: Option<String>,
    },
    /// Immutable terminal result of this operator-requested run.
    Finished {
        /// Known application result; timeout and cancellation require VM termination.
        result: Outcome,
    },
}

/// One separately inspectable run, including its bounded automatic attempts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Run {
    /// Last worker-loss incident. Stale running facts cannot resolve this attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailability: Option<crate::failure::Uncertainty>,
    /// Independent of operator request, revision, instance, and attempt identities.
    pub id: JobRunId,
    /// Owning declaration, retained after removal.
    pub workload: WorkloadId,
    /// Immutable input for this run.
    pub revision: RevisionId,
    /// Attempts observed past preparation or with uncertain execution. Waiting
    /// preparation does not consume this count, including on automatic retries.
    pub attempts: u16,
    /// Last known failure while waiting for a permitted retry.
    pub last_failure: Option<Outcome>,
    /// Current finite lifecycle.
    pub state: State,
}

/// Explicit rerun of a terminal or uncertain finite job.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryRequest {
    /// Stable mutation identity, independently replayable after later runs.
    pub request_id: RequestId,
    /// Explicit acknowledgement that uncertain application effects may repeat.
    #[serde(default)]
    pub allow_unknown: bool,
}

#[cfg(target_os = "linux")]
pub(crate) mod runtime;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_startup_rejections_do_not_spend_the_remaining_retry_budget() {
        use crate::error::Category;
        let settings = Settings {
            retry: RetryPolicy::OnFailure,
            max_attempts: 3,
            ..Settings::default()
        };
        for (code, retry) in [
            (Category::PermissionDenied, false),
            (Category::InvalidInput, false),
            (Category::Conflict, false),
            (Category::NotFound, false),
            (Category::QuotaExceeded, false),
            (Category::Busy, true),
            (Category::StorageFull, true),
            (Category::TimedOut, true),
            (Category::Internal, true),
        ] {
            let result = Outcome::Failed {
                attempt: Some(AttemptId::new()),
                reason: "same diagnostic".into(),
                code: Some(code),
            };
            assert_eq!(settings.permits_retry(&result, 1), retry, "{code:?}");
        }
    }

    #[test]
    fn retries_stop_at_the_run_budget_and_never_retry_success_or_cancellation() {
        let settings = Settings {
            retry: RetryPolicy::OnFailure,
            max_attempts: 3,
            ..Settings::default()
        };
        let failed = Outcome::Failed {
            code: None,
            attempt: None,
            reason: "launch failed".into(),
        };
        assert!(settings.permits_retry(&failed, 2));
        assert!(!settings.permits_retry(&failed, 3));
        assert!(!Settings::default().permits_retry(&failed, 1));
        assert!(!settings.permits_retry(&Outcome::Cancelled { attempt: None }, 1));
        assert!(!settings.permits_retry(
            &Outcome::Exited {
                attempt: AttemptId::new(),
                outcome: cell_protocol::ExitOutcome::Code(0)
            },
            1
        ));
        assert!(settings.permits_retry(
            &Outcome::Exited {
                attempt: AttemptId::new(),
                outcome: cell_protocol::ExitOutcome::Signal(9)
            },
            1
        ));
    }

    #[test]
    fn invalid_budgets_are_rejected_and_delay_is_bounded() {
        for value in [0, 17, u16::MAX] {
            assert!(
                Settings {
                    max_attempts: value,
                    ..Settings::default()
                }
                .validate()
                .is_err()
            );
        }
        assert!(
            Settings {
                max_attempts: 2,
                ..Settings::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            Settings {
                timeout_ms: Some(99),
                ..Settings::default()
            }
            .validate()
            .is_err()
        );
        let settings = Settings::default();
        assert_eq!(settings.delay_ms(1), 1000);
        assert_eq!(settings.delay_ms(3), 4000);
        assert_eq!(settings.delay_ms(u16::MAX), 60000);
    }
}
