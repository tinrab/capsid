pub(crate) mod controller;

use cell_model::{
    Instance, ObservedState, OperationSource, StartupStage, restart::Policy, time::Backoff,
};

pub(crate) const INITIAL_DELAY_MS: u64 = 1_000;

pub(crate) const MAX_DELAY_MS: u64 = 60_000;

pub(crate) const RESET_AFTER_MS: u64 = 60_000;

pub(crate) fn delay_ms(consecutive: u32) -> u64 {
    Backoff {
        initial_ms: INITIAL_DELAY_MS,
        max_ms: MAX_DELAY_MS,
    }
    .delay_ms(consecutive)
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
}
