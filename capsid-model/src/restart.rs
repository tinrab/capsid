use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, Instance, ObservedState, OperationSource, RequestId, StartupStage,
    error::{Error, Result},
    time::{Backoff, BootTime},
};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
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

    pub fn validate(self, auto_remove: bool) -> Result<()> {
        if auto_remove && !self.is_never() {
            return Err(Error::invalid(
                "automatic restart cannot be combined with automatic removal",
            ));
        }
        Ok(())
    }
}

impl fmt::Display for Policy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Never => "never",
            Self::OnFailure => "on_failure",
            Self::UnlessStopped => "unless_stopped",
        })
    }
}

impl FromStr for Policy {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "never" => Ok(Self::Never),
            "on_failure" => Ok(Self::OnFailure),
            "unless_stopped" => Ok(Self::UnlessStopped),
            _ => Err(Error::invalid(
                "restart policy requires never, on_failure, or unless_stopped",
            )),
        }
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

pub const INITIAL_DELAY_MS: u64 = 1_000;

pub const MAX_DELAY_MS: u64 = 60_000;

pub const RESET_AFTER_MS: u64 = 60_000;

pub fn delay_ms(consecutive: u32) -> u64 {
    Backoff {
        initial_ms: INITIAL_DELAY_MS,
        max_ms: MAX_DELAY_MS,
    }
    .delay_ms(consecutive)
}

pub fn decision(policy: Policy, observed: &ObservedState) -> Decision {
    use capsid_protocol::ExitOutcome;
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
pub enum Decision {
    Keep,
    Retry,
    Finish,
    BlockUnknown,
}

#[derive(Clone, Copy)]
pub enum Origin<'a> {
    Operator,
    Rollout,
    Job { previous: Option<&'a ObservedState> },
    Policy { previous: &'a ObservedState },
}

impl Origin<'_> {
    pub fn source(self) -> OperationSource {
        match self {
            Self::Operator => OperationSource::Operator,
            Self::Rollout => OperationSource::Rollout,
            Self::Job { .. } => OperationSource::Job,
            Self::Policy { .. } => OperationSource::Restart,
        }
    }
}

pub fn unallocated_admission(instance: &Instance) -> bool {
    instance.previous_attempt.is_none()
        && matches!(
            instance.observed,
            ObservedState::Failed {
                stage: StartupStage::Admission,
                ..
            }
        )
}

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
                    outcome: Some(capsid_protocol::ExitOutcome::Code(0))
                }
            ),
            Decision::Finish
        );
    }
}
