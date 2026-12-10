use capsid_database::Result;
use capsid_model::{
    autoscale::Source,
    publication::Admission,
    workload::{Revision, State, Workload},
};

use crate::controller::ControllerStore;

impl ControllerStore {
    pub fn admission(&self, workload: &Workload, revision: &Revision) -> Result<Admission> {
        let control = self.get_autoscale(workload.id)?;
        // A connection to a service without `[http]` waits only if it can wake it.
        let wakes = control.as_ref().is_some_and(|control| {
            control.mode.is_active()
                && match control.policy.source {
                    Source::Http { .. } => true,
                    Source::Connections { .. } => control.policy.min_replicas == 0,
                    Source::Queue { .. } => false,
                }
        });
        let mut wanted = workload
            .replicas
            .iter()
            .filter(|replica| !matches!(replica.state, State::Retiring { .. } | State::Removed))
            .peekable();
        Ok(Admission {
            generation: control.map_or(0, |control| control.generation),
            hold: wakes || revision.spec.http.is_some() && workload.desired_replicas > 0,
            // Workers that are on their way to a new leader may have room.
            full: !self.commits().workers_returning()
                && wanted.peek().is_some()
                && wanted
                    .all(|replica| replica.state == State::Pending && replica.blocked.is_some()),
        })
    }
}
