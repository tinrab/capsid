//! Derive execution status from owned launches, including cleanup of historical attempts.

use crate::{
    domain::{DesiredState, Instance, ObservedState},
    workload::{Lifecycle, State, Workload},
};
use serde::{Deserialize, Serialize};

use super::{Control, Mode, Progress, queue};

/// Observable queue and HTTP service execution lifecycle, without treating a desired zero as termination proof.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ExecutionLifecycle {
    /// The operator owns the count until an explicit resume.
    Paused,
    /// Declaration removal is waiting for owned cleanup.
    Removing,
    /// The declaration name is released and automatic activation is disabled.
    Removed,
    /// A worker must stop claiming tasks and acknowledge no active work.
    Quiescing,
    /// The claim barrier remains until cancellation is acknowledged.
    Cancelling,
    /// Retained launches or replica cleanup still prevent sleep or another activation.
    Retiring,
    /// A withdrawn HTTP attempt is finishing its captured requests.
    Draining,
    /// No replica or historical launch retains execution or disk resources.
    Asleep,
    /// Accepted replicas have not yet provided a ready worker.
    Waking {
        /// Admission, acquisition, or observation wait, if currently known.
        blocked: Option<String>,
    },
    /// At least one current worker is ready to accept application tasks.
    Running,
}

impl ExecutionLifecycle {
    pub(crate) fn observe(
        control: &Control,
        queue: &queue::State,
        workload: &Workload,
        instances: &[Instance],
    ) -> Self {
        match workload.state {
            Lifecycle::Removed => return Self::Removed,
            Lifecycle::Deleting => return Self::Removing,
            Lifecycle::Active => {}
        }
        if matches!(control.mode, Mode::Paused { .. }) {
            return Self::Paused;
        }
        if let Some(operation) = &queue.retirement {
            match operation.phase {
                queue::Phase::Quiescing { .. } | queue::Phase::Idle => return Self::Quiescing,
                queue::Phase::Cancelling { .. } => return Self::Cancelling,
                queue::Phase::Retiring { .. } => return Self::Retiring,
                queue::Phase::Cancelled | queue::Phase::Completed => {}
            }
        }
        Self::execution(control, workload, instances)
    }

    pub(crate) fn execution(
        control: &Control,
        workload: &Workload,
        instances: &[Instance],
    ) -> Self {
        match workload.state {
            Lifecycle::Removed => return Self::Removed,
            Lifecycle::Deleting => return Self::Removing,
            Lifecycle::Active => {}
        }
        if matches!(control.mode, Mode::Paused { .. }) {
            return Self::Paused;
        }
        if workload
            .replicas
            .iter()
            .any(|replica| matches!(replica.state, State::Retiring { .. }))
        {
            return Self::Draining;
        }
        if workload.desired_replicas == 0 {
            return if instances.is_empty()
                && workload
                    .replicas
                    .iter()
                    .all(|replica| replica.state == State::Removed)
            {
                Self::Asleep
            } else {
                Self::Retiring
            };
        }
        if workload.replicas.iter().any(|replica| {
            replica.revision == workload.revision
                && instances.iter().any(|instance| {
                    replica.state
                        == (State::Bound {
                            instance: instance.id,
                        })
                        && instance.desired == DesiredState::Running
                        && matches!(instance.observed,
                            ObservedState::Running { application_ready, .. }
                            if application_ready || instance.spec.process.readiness.is_none())
                })
        }) {
            return Self::Running;
        }
        let blocked = workload
            .replicas
            .iter()
            .find_map(|replica| replica.blocked.clone())
            .or_else(|| match &control.progress {
                Progress::Blocked { reason } => Some(reason.clone()),
                _ => None,
            });
        Self::Waking { blocked }
    }
}
