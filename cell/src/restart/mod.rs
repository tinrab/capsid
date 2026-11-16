use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{AttemptId, Instance, ObservedState, OperationSource, RequestId, StartupStage},
    error::{Error, Result},
};

pub const INITIAL_DELAY_MS: u64 = 1_000;

pub const MAX_DELAY_MS: u64 = 60_000;

pub const RESET_AFTER_MS: u64 = 60_000;

pub fn validate(policy: Policy, auto_remove: bool) -> Result<()> {
    if auto_remove && !policy.is_never() {
        return Err(Error::invalid(
            "automatic restart cannot be combined with automatic removal",
        ));
    }
    Ok(())
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Policy {
    #[default]
    Never,

    OnFailure,

    UnlessStopped,
}

impl Policy {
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
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "never" => Ok(Self::Never),
            "on-failure" => Ok(Self::OnFailure),
            "unless-stopped" => Ok(Self::UnlessStopped),
            _ => Err(Error::invalid(
                "restart policy requires never, on-failure, or unless-stopped",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootTime {
    pub boot_id: String,

    pub millis: u64,
}

impl BootTime {
    pub fn after(&self, delay_ms: u64) -> Self {
        Self {
            boot_id: self.boot_id.clone(),
            millis: self.millis.saturating_add(delay_ms),
        }
    }

    pub fn reached_by(&self, now: &Self) -> bool {
        self.boot_id == now.boot_id && self.millis <= now.millis
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub attempt: AttemptId,

    pub previous: ObservedState,

    pub stop_request: RequestId,

    pub start_request: RequestId,

    pub delay_ms: u64,

    pub not_before: BootTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Waiting {
    History,

    Termination,

    Management,

    Capacity { reason: String },
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Phase {
    #[default]
    Disabled,

    Watching {
        running_since: Option<BootTime>,
    },

    Backoff {
        plan: Box<Plan>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        waiting: Option<Waiting>,
    },

    Suspended,

    Finished,

    Blocked {
        reason: String,
    },
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Control {
    pub restarts: u64,

    pub consecutive: u32,

    pub phase: Phase,
}

impl Control {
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

    pub fn is_disabled(&self) -> bool {
        self == &Self::default()
    }
}

pub fn delay_ms(consecutive: u32) -> u64 {
    INITIAL_DELAY_MS
        .saturating_mul(1_u64 << consecutive.saturating_sub(1).min(16))
        .min(MAX_DELAY_MS)
}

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
    pub(crate) fn source(self) -> OperationSource {
        match self {
            Self::Operator => OperationSource::Operator,
            Self::Rollout => OperationSource::Rollout,
            Self::Job { .. } => OperationSource::Job,
            Self::Policy { .. } => OperationSource::Restart,
        }
    }
}

pub(crate) fn unallocated_admission(instance: &Instance) -> bool {
    instance.previous_attempt.is_none()
        && matches!(
            instance.observed,
            ObservedState::Failed {
                stage: StartupStage::Admission,
                ..
            }
        )
}

pub(crate) mod runtime;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_backoff_doubles_caps_and_survives_counter_saturation() {
        assert_eq!(
            (1..=8).map(delay_ms).collect::<Vec<_>>(),
            vec![1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000]
        );
        assert_eq!(delay_ms(u32::MAX), MAX_DELAY_MS);
    }

    #[test]
    fn test_uncertain_outcomes_require_the_policy_that_explicitly_allows_recovery() {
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
    fn test_boot_relative_deadlines_never_compare_different_host_boots() {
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
