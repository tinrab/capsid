pub mod group;
pub mod schedule;

use capsid_core::{
    Category, is_default, named_enum, range,
    units::{DAY_MS, MINUTE_MS},
};
use capsid_protocol::{ExitOutcome, reason};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, Instance, JobRunId, ObservedState, OperationId, RequestId, RevisionId, Validate,
    WorkloadId,
    error::{Error, Result},
    failure::Uncertainty,
    placement::Blocked,
    time::{RetryPolicy, UnixMillis},
};

const MIN_BACKOFF_MS: u64 = 100;

const MAX_BACKOFF_MS: u64 = MINUTE_MS;

const MAX_RETRY_DELAY_MS: u64 = MINUTE_MS;

pub const MAX_ATTEMPTS: u16 = 16;

pub(crate) const MIN_TIMEOUT_MS: u64 = 100;

pub(crate) const MAX_TIMEOUT_MS: u64 = DAY_MS;

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Retry {
        #[default]
        Never = "never",
        OnFailure = "on_failure",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub retry: Retry,

    pub max_attempts: u16,

    pub backoff_ms: u64,

    pub timeout_ms: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,

    #[serde(skip_serializing_if = "is_default")]
    pub concurrency: schedule::Concurrency,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            retry: Retry::Never,
            max_attempts: 1,
            backoff_ms: 1000,
            timeout_ms: None,
            schedule: None,
            timezone: None,
            concurrency: schedule::Concurrency::Skip,
        }
    }
}

impl Settings {
    pub fn scheduled(&self) -> Result<Option<schedule::Schedule>> {
        self.schedule
            .as_deref()
            .map(|pattern| schedule::Schedule::create(pattern, self.timezone.as_deref()))
            .transpose()
    }

    pub fn permits_retry(&self, result: &Outcome, attempts: u16) -> bool {
        self.retry == Retry::OnFailure
            && attempts < self.max_attempts
            && result.failed()
            && !matches!(result, Outcome::Failed {category: Some(category), ..} if category.is_terminal_startup_rejection())
    }

    pub fn delay_ms(&self, attempts: u16) -> u64 {
        RetryPolicy {
            initial_ms: self.backoff_ms,
            max_ms: MAX_RETRY_DELAY_MS,
        }
        .delay_ms(u32::from(attempts))
    }
}

impl Validate for Settings {
    fn validate(&self) -> Result<()> {
        range::check("max_attempts", self.max_attempts, 1..=MAX_ATTEMPTS)?;
        range::check(
            "backoff_ms",
            self.backoff_ms,
            MIN_BACKOFF_MS..=MAX_BACKOFF_MS,
        )?;
        if let Some(timeout_ms) = self.timeout_ms {
            range::check("timeout_ms", timeout_ms, MIN_TIMEOUT_MS..=MAX_TIMEOUT_MS)?;
        }

        if self.retry == Retry::Never && self.max_attempts != 1 {
            return Err(Error::invalid("retry='never' requires max_attempts = 1"));
        }

        if self.schedule.is_none()
            && (self.timezone.is_some() || self.concurrency != schedule::Concurrency::Skip)
        {
            return Err(Error::invalid(
                "job timezone and concurrency apply only with a schedule",
            ));
        }

        self.scheduled()?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "JobOutcome"))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Outcome {
    Exited {
        attempt: AttemptId,

        outcome: ExitOutcome,
    },

    Failed {
        attempt: Option<AttemptId>,

        reason: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        category: Option<Category>,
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
                outcome: ExitOutcome::Code(0),
                ..
            } | Self::Cancelled { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RetryPlan {
    pub attempt: AttemptId,

    pub previous: ObservedState,

    pub accepted_operation: OperationId,

    pub stop: RequestId,

    pub start: RequestId,

    pub not_before: UnixMillis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "JobState"))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Pending,

    Preparing {
        attempt: AttemptId,
    },

    Watching {
        attempt: AttemptId,

        started_at: UnixMillis,
    },

    Unknown {
        attempt: AttemptId,

        reason: String,

        started_at: UnixMillis,
    },

    Stopping {
        attempt: AttemptId,

        stop: RequestId,

        timed_out: bool,
    },

    Retrying {
        plan: Box<RetryPlan>,

        blocked: Option<Blocked>,
    },

    Finished {
        result: Outcome,
    },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StateKind {
        Pending = "pending",
        Preparing = "preparing",
        Watching = "watching",
        Unknown = "unknown",
        Stopping = "stopping",
        Retrying = "retrying",
        Finished = "finished",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Pending => StateKind::Pending,
            Self::Preparing { .. } => StateKind::Preparing,
            Self::Watching { .. } => StateKind::Watching,
            Self::Unknown { .. } => StateKind::Unknown,
            Self::Stopping { .. } => StateKind::Stopping,
            Self::Retrying { .. } => StateKind::Retrying,
            Self::Finished { .. } => StateKind::Finished,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RetryRequest {
    pub request_id: RequestId,

    #[serde(default)]
    pub allow_unknown: bool,
}

pub fn known(instance: &Instance) -> Option<Outcome> {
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
            category,
        } => Some(Outcome::Failed {
            category: *category,
            attempt: Some(instance.attempt),
            reason: reason::truncate(&format!("{stage:?}: {reason}")),
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_explicit_startup_rejections_do_not_spend_the_remaining_retry_budget() {
        let settings = Settings {
            retry: Retry::OnFailure,
            max_attempts: 3,
            ..Settings::default()
        };
        for (category, retry) in [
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
                category: Some(category),
            };
            assert_eq!(settings.permits_retry(&result, 1), retry, "{category:?}");
        }
    }

    #[test]
    fn test_retries_stop_at_the_run_budget_and_never_retry_success_or_cancellation() {
        let settings = Settings {
            retry: Retry::OnFailure,
            max_attempts: 3,
            ..Settings::default()
        };
        let failed = Outcome::Failed {
            category: None,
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
                outcome: ExitOutcome::Code(0)
            },
            1
        ));
        assert!(settings.permits_retry(
            &Outcome::Exited {
                attempt: AttemptId::new(),
                outcome: ExitOutcome::Signal(9)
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
