use std::io::{Error, Result};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{
        AttemptId, Instance, JobRunId, ObservedState, OperationId, RequestId, RevisionId,
        WorkloadId,
    },
    failure::Uncertainty,
    restart::BootTime,
};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RetryPolicy {
    #[default]
    Never,

    OnFailure,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub retry: RetryPolicy,

    pub max_attempts: u16,

    pub backoff_ms: u64,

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
    pub fn validate(&self) -> Result<()> {
        if !(1..=16).contains(&self.max_attempts)
            || !(100..=60000).contains(&self.backoff_ms)
            || self
                .timeout_ms
                .is_some_and(|timeout| !(100..=86_400_000).contains(&timeout))
            || self.retry == RetryPolicy::Never && self.max_attempts != 1
        {
            return Err(Error::other(
                "job max_attempts must be 1..16, backoff_ms 100..60000, timeout_ms 100..86400000; retry='never' requires one attempt",
            ));
        }
        Ok(())
    }

    pub fn permits_retry(&self, result: &Outcome, attempts: u16) -> bool {
        self.retry == RetryPolicy::OnFailure
            && attempts < self.max_attempts
            && result.failed()
            && !matches!(result, Outcome::Failed {code: Some(code), ..} if code.is_terminal_startup_rejection())
    }

    pub fn delay_ms(&self, attempts: u16) -> u64 {
        self.backoff_ms
            .saturating_mul(1u64 << attempts.saturating_sub(1).min(16))
            .min(60000)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Outcome {
    Exited {
        attempt: AttemptId,

        outcome: cell_protocol::ExitOutcome,
    },

    Failed {
        attempt: Option<AttemptId>,

        reason: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<crate::error::Category>,
    },

    TimedOut {
        attempt: AttemptId,

        observed: ObservedState,
    },

    Cancelled {
        attempt: Option<AttemptId>,
    },
}

impl Outcome {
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

pub(crate) fn known(instance: &Instance) -> Option<Outcome> {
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetryPlan {
    pub attempt: AttemptId,

    pub previous: ObservedState,

    pub accepted_operation: OperationId,

    pub stop: RequestId,

    pub start: RequestId,

    pub delay_ms: u64,

    pub not_before: BootTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum State {
    Pending,

    Preparing {
        attempt: AttemptId,
    },

    Watching {
        attempt: AttemptId,

        started: BootTime,
    },

    Unknown {
        attempt: AttemptId,

        reason: String,

        started: BootTime,
    },

    Stopping {
        attempt: AttemptId,

        stop: RequestId,

        timed_out: bool,
    },

    Retrying {
        plan: Box<RetryPlan>,

        blocked: Option<String>,
    },

    Finished {
        result: Outcome,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Run {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailability: Option<Uncertainty>,

    pub id: JobRunId,

    pub workload: WorkloadId,

    pub revision: RevisionId,

    pub attempts: u16,

    pub last_failure: Option<Outcome>,

    pub state: State,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryRequest {
    pub request_id: RequestId,

    #[serde(default)]
    pub allow_unknown: bool,
}

#[cfg(target_os = "linux")]
pub(crate) mod runtime;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_explicit_startup_rejections_do_not_spend_the_remaining_retry_budget() {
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
    fn test_retries_stop_at_the_run_budget_and_never_retry_success_or_cancellation() {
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
    fn test_invalid_budgets_are_rejected_and_delay_is_bounded() {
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
