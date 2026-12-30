use capsid_core::{
    named_enum,
    units::{MINUTE_MS, SECOND_MS},
};
use capsid_protocol::ExitOutcome;
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, Instance, ObservedState, OperationSource, RequestId, StartupStage,
    error::{Error, Result},
    time::{RetryPolicy, UnixMillis},
};

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "RestartPolicy"))]
    pub enum Policy {
        #[default]
        Never = "never",
        OnFailure = "on_failure",
        UnlessStopped = "unless_stopped",
    }
}

impl Policy {
    pub fn is_never(&self) -> bool {
        *self == Self::Never
    }

    pub fn check(self, auto_remove: bool) -> Result<()> {
        if auto_remove && !self.is_never() {
            return Err(Error::invalid(
                "automatic restart cannot be combined with automatic removal",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub attempt: AttemptId,

    pub previous: ObservedState,

    pub stop_request: RequestId,

    pub start_request: RequestId,

    pub not_before: UnixMillis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "RestartWaiting"))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Waiting {
    History,

    Termination,

    Capacity { reason: String },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "RestartPhase"))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Phase {
    #[default]
    Disabled,

    Watching {
        running_since: Option<UnixMillis>,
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

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Control {
    pub restarts: u64,

    pub consecutive: u32,

    pub phase: Phase,
}

impl Phase {
    // Where the restarts of a new execution begin. With `Disabled` nobody asks
    // for a decision.
    pub fn initial(policy: Policy) -> Self {
        if policy.is_never() {
            Self::Disabled
        } else {
            Self::Watching {
                running_since: None,
            }
        }
    }
}

impl Control {
    pub fn new(policy: Policy) -> Self {
        Self {
            phase: Phase::initial(policy),
            ..Self::default()
        }
    }
}

const INITIAL_DELAY_MS: u64 = SECOND_MS;

pub(crate) const MAX_DELAY_MS: u64 = MINUTE_MS;

pub const RESET_AFTER_MS: u64 = MINUTE_MS;

pub fn delay_ms(consecutive: u32) -> u64 {
    RetryPolicy {
        initial_ms: INITIAL_DELAY_MS,
        max_ms: MAX_DELAY_MS,
    }
    .delay_ms(consecutive)
}

// `Policy::Never` is about a program that ended by itself.
pub fn decision(policy: Policy, observed: &ObservedState) -> Decision {
    match observed {
        ObservedState::Interrupted { .. } => Decision::Retry,
        _ if policy == Policy::Never => Decision::Keep,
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
    fn test_policies_decide_what_starts_again() {
        let interrupted = ObservedState::Interrupted {
            outcome: Some(ExitOutcome::Code(0)),
        };
        for policy in [Policy::Never, Policy::OnFailure, Policy::UnlessStopped] {
            assert_eq!(decision(policy, &interrupted), Decision::Retry);
        }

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
                    outcome: Some(ExitOutcome::Code(0))
                }
            ),
            Decision::Finish
        );
    }
}
