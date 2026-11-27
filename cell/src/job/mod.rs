pub(crate) mod controller;
pub mod group;

use cell_model::{Instance, ObservedState, job::Outcome};

use cell_host::reason;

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
            reason: reason::truncate(&format!("{stage:?}: {reason}")),
        }),
        _ => None,
    }
}
