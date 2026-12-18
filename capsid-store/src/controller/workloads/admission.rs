use capsid_database::Result;
use capsid_model::{
    autoscale::Source,
    publication::Admission,
    workload::{State, Workload},
};

use crate::controller::{ControllerStore, instances};

impl ControllerStore {
    // The ordinals of a workload's replicas that sleep, are falling asleep, or
    // are waking.
    pub(crate) fn sleeping_ordinals(&self, workload: &Workload) -> Result<Vec<u16>> {
        let mut ordinals = Vec::new();
        for replica in &workload.replicas {
            if let State::Bound { instance } = replica.state
                && instances::find(&self.connection, instance)?.sleep.is_some()
            {
                ordinals.push(replica.ordinal);
            }
        }
        Ok(ordinals)
    }

    pub fn admission(&self, workload: &Workload) -> Result<Admission> {
        let control = self.get_autoscale(workload.id)?;
        // A connection waits only if it can wake the service.
        let scales = control.as_ref().is_some_and(|control| {
            control.mode.is_active()
                && match control.policy.source {
                    Source::Http { .. } => true,
                    Source::Connections { .. } => control.policy.min_replicas == 0,
                    Source::Queue { .. } => false,
                }
        });
        let sleeps = workload.desired_replicas > 0
            && (self
                .find_workload_revision(workload.revision)?
                .spec
                .sleep_after_ms
                .is_some()
                || !self.sleeping_ordinals(workload)?.is_empty());
        let mut wanted = workload
            .replicas
            .iter()
            .filter(|replica| !matches!(replica.state, State::Retiring { .. } | State::Removed))
            .peekable();
        Ok(Admission {
            generation: control.map_or(0, |control| control.generation),
            hold: scales || sleeps,
            // Workers that are on their way to a new leader may have room.
            full: !self.commits().workers_returning()
                && wanted.peek().is_some()
                && wanted
                    .all(|replica| replica.state == State::Pending && replica.blocked.is_some()),
        })
    }
}
