use capsid_database::{Result, StoreError};
use capsid_model::{
    Instance,
    placement::Blocked,
    workload::{Allowance, BUDGET_REASON, Replica, State, UpdateStrategy, Workload},
};
use rusqlite::Connection;

use crate::controller::{ControllerStore, drain, failure, instances::find_instance, relocations};

// What decides whether a stop-before-start rollout waits on the budget.
struct Update {
    generation: u64,

    // An update that stops replicas first, with no rollout under way and
    // not halted; only then is the budget all it waits on.
    waiting: bool,
}

// What `workload`'s disruption budget allows now, if it has one.
pub(crate) fn allowance(connection: &Connection, workload: &Workload) -> Result<Option<Allowance>> {
    let Some(budget) = workload.disruption else {
        return Ok(None);
    };
    let mut ready: u16 = 0;
    for replica in &workload.replicas {
        if replica_ready(connection, replica)? {
            ready += 1;
        }
    }
    Ok(Some(Allowance {
        budget,
        ready,
        required: budget.required(workload.desired_replicas),
    }))
}

// The allowance that keeps a voluntary disruption from taking `instance`
// down now, when `taken` other disruptions of the workload are already
// decided. Taking down a replica that is not ready costs nothing.
pub(crate) fn holds(
    connection: &Connection,
    workload: &Workload,
    instance: &Instance,
    taken: u16,
) -> Result<Option<Allowance>> {
    let Some(allowance) = allowance(connection, workload)? else {
        return Ok(None);
    };
    if allowance.spare() > taken || !instance_ready(connection, instance)? {
        return Ok(None);
    }
    Ok(Some(allowance))
}

// Refuses a voluntary disruption of `instance` that its workload's budget
// does not allow.
pub(crate) fn admit(
    connection: &Connection,
    workload: &Workload,
    instance: &Instance,
) -> Result<()> {
    match holds(connection, workload, instance, 0)? {
        Some(allowance) => Err(StoreError::busy(allowance.reason())),
        None => Ok(()),
    }
}

// Sets the blocked reason of each ready replica that a voluntary disruption
// waits to take down until the budget allows, and clears it once nothing
// waits; a replica blocked for another reason keeps that reason.
pub(crate) fn mark(connection: &Connection, workload: &mut Workload) -> Result<()> {
    let held = allowance(connection, workload)?.filter(|allowance| allowance.spare() == 0);
    let update = Update {
        generation: workload.template_generation,
        waiting: workload.update.strategy == UpdateStrategy::StopBeforeStart
            && !workload.replicas.iter().any(|replica| {
                replica
                    .rollout
                    .as_ref()
                    .is_some_and(|rollout| !rollout.phase.terminal())
            })
            && !workload
                .update_status
                .as_ref()
                .is_some_and(|status| status.state.halted()),
    };
    for replica in &mut workload.replicas {
        let marked = replica
            .blocked
            .as_ref()
            .is_some_and(|blocked| blocked.reason.starts_with(BUDGET_REASON));
        match held {
            Some(allowance) if waits(connection, replica, &update)? => {
                if replica.blocked.is_none() || marked {
                    replica.blocked = Some(Blocked::new(&allowance.reason(), None));
                }
            }
            _ if marked => replica.blocked = None,
            _ => {}
        }
    }
    Ok(())
}

// Whether a drain move or `update` would take `replica` down now if the
// budget allowed it.
fn waits(connection: &Connection, replica: &Replica, update: &Update) -> Result<bool> {
    let State::Bound { instance } = replica.state else {
        return Ok(false);
    };
    let instance = find_instance(connection, instance)?;
    if !instance_ready(connection, &instance)? {
        return Ok(false);
    }

    if update.waiting && !replica.targets(update.generation) {
        return Ok(true);
    }

    let Some(node) = instance.worker else {
        return Ok(false);
    };
    match drain::draining(connection, node)? {
        Some(drain) => relocations::drain_pending(connection, &instance, drain.request_id),
        None => Ok(false),
    }
}

// A replica counts as ready when its instance serves traffic and no move or
// stop-before-start rollout has started to take it down.
fn replica_ready(connection: &Connection, replica: &Replica) -> Result<bool> {
    let State::Bound { instance } = replica.state else {
        return Ok(false);
    };
    if replica.rollout.as_ref().is_some_and(|rollout| {
        !rollout.phase.terminal() && rollout.settings.strategy == UpdateStrategy::StopBeforeStart
    }) {
        return Ok(false);
    }
    instance_ready(connection, &find_instance(connection, instance)?)
}

pub(crate) fn instance_ready(connection: &Connection, instance: &Instance) -> Result<bool> {
    if !instance.serves_traffic() || relocations::moving(connection, instance)?.is_some() {
        return Ok(false);
    }
    match instance.worker {
        Some(node) => Ok(failure::unavailable(connection, node)?.is_none()),
        None => Ok(true),
    }
}

impl ControllerStore {
    pub fn workload_allowance(&self, workload: &Workload) -> Result<Option<Allowance>> {
        allowance(&self.connection, workload)
    }
}

#[cfg(test)]
mod tests;
