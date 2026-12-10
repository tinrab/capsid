use std::collections::{BTreeMap, BTreeSet};

use capsid_error::Result;
use capsid_model::{
    AttemptId, DesiredState, NodeId,
    publication::PublicationTarget,
    workload::{State, Workload},
};
use capsid_store::ControllerStore;

// The replicas that a service is meant to have, and what keeps their number
// from changing.
pub(crate) struct Service {
    // Those that are ready.
    pub ready: Vec<PublicationTarget>,

    // Those that are not, or not yet.
    pub unready: usize,

    // What runs for any of them, ready or not.
    pub attempts: BTreeMap<AttemptId, NodeId>,

    // Why a replica waits for a worker.
    room: Option<String>,

    updating: bool,

    suspended: bool,

    // Instances of earlier replicas that are not gone yet count here too.
    instances: usize,
}

impl Service {
    pub(crate) fn read(store: &ControllerStore, workload: &Workload) -> Result<Self> {
        let mut service = Self {
            ready: Vec::new(),
            unready: 0,
            attempts: BTreeMap::new(),
            room: None,
            updating: false,
            suspended: false,
            instances: store.list_workload_instances(workload.id)?.len(),
        };
        for replica in &workload.replicas {
            if matches!(
                replica.state,
                State::Retiring { .. } | State::Deleting { .. } | State::Removed
            ) {
                continue;
            }

            service.updating |= replica.revision != workload.revision
                || replica.generation != workload.template_generation
                || replica
                    .rollout
                    .as_ref()
                    .is_some_and(|rollout| !rollout.phase.terminal());
            let State::Bound { instance } = replica.state else {
                service.unready += 1;
                if let Some(blocked) = &replica.blocked {
                    service.room = Some(blocked.reason.clone());
                }

                continue;
            };
            let instance = store.find_instance(instance)?;
            service.attempts.insert(instance.attempt, instance.worker);
            if instance.desired == DesiredState::Running && instance.observed_ready() {
                service.ready.push(PublicationTarget {
                    revision: replica.revision,
                    instance: instance.id,
                    attempt: instance.attempt,
                });
                continue;
            }

            service.unready += 1;
            service.suspended |=
                instance.desired != DesiredState::Running && store.manually_stopped(&instance)?;
        }
        Ok(service)
    }

    pub(crate) fn workers(&self) -> BTreeSet<NodeId> {
        self.attempts.values().copied().collect()
    }

    // Why the count must not change to `target` now.
    pub(crate) fn holds(&self, workload: &Workload, target: u16) -> Option<String> {
        if self.suspended {
            return Some("a replica is manually suspended; start it to go on".into());
        }

        if target < workload.desired_replicas {
            return self
                .updating
                .then(|| "the count does not fall during an update".into());
        }

        if workload.desired_replicas == 0 && self.instances > 0 {
            return Some("waiting until the last replicas are gone".into());
        }

        if let Some(reason) = &self.room {
            return Some(format!("a replica still waits for a worker: {reason}"));
        }

        // New replicas get the new revision, so more of them would spread one
        // that nobody has approved, or that has failed.
        let update = workload.update_status.as_ref()?;
        if update.state.halted() {
            return Some("the last update is halted; resolve it to add replicas".into());
        }

        (self.updating && workload.update.canary > 0 && !update.promoted)
            .then(|| "canaries wait for promotion".into())
    }
}
