// A replica whose workload sets `handover_ms` hears that Capsid will stop it,
// and the stop waits until its attempt answers or the time runs out.

use capsid_database::{Result, StoreError};
use capsid_model::{
    AttemptId, DesiredState, InstanceId, ObservedState, Operation, OperationKind, RequestId,
    ledger::{Claimant, Ledger, Writer},
    time::UnixMillis,
    workload::{Handover, Replica, State, StopReason, Workload},
};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore, failure,
        instances::{self, update_instance},
        ledgers,
        workloads::{cleanup_request, get_owner},
    },
    named,
};

// The instance whose attempt holds the claim of shard 0 of the ledger that
// `workload`'s `[disruption]` names, as its sequencer last reported; it stops
// after the other replicas.
pub(crate) fn holder(connection: &Connection, workload: &Workload) -> Result<Option<InstanceId>> {
    let Some(name) = &workload.disruption.ledger else {
        return Ok(None);
    };
    let Some(ledger) = named::get_in::<Ledger>(connection, workload.project, name)? else {
        return Ok(None);
    };
    let first = ledgers::get_numbered(connection, ledger.id, 0)?;
    Ok(match first.and_then(|shard| shard.holder) {
        Some(Claimant {
            writer: Writer::Attempt { instance, .. },
            ..
        }) => Some(instance),
        _ => None,
    })
}

// Whether `replica` runs the instance that holds the ledger's claim.
pub(crate) fn holds(replica: &Replica, holder: Option<InstanceId>) -> bool {
    matches!(replica.state, State::Bound { instance } if Some(instance) == holder)
}

// Why `request` stops a replica of `workload`, when it is a stop that hands
// over: a retirement's, or the stop of the replica an update or a drain
// replaces.
fn reason(workload: &Workload, request: RequestId) -> Option<StopReason> {
    workload.replicas.iter().find_map(|replica| {
        if let State::Retiring { stop, .. } = replica.state
            && stop == request
        {
            return Some(StopReason::Retire);
        }

        let rollout = replica.rollout.as_ref()?;
        (rollout.stop == request).then_some(if rollout.migration.is_some() {
            StopReason::Drain
        } else {
            StopReason::Update
        })
    })
}

// Whether a stop of `id` may go on, for the reason `reason` gives of its
// workload. The first time it may not, the instance records the handover,
// which its worker tells it of.
fn gate(
    connection: &Connection,
    id: InstanceId,
    now: UnixMillis,
    reason: impl FnOnce(&Workload) -> Option<StopReason>,
) -> Result<bool> {
    let mut instance = instances::find(connection, id)?;
    if instance.desired != DesiredState::Running
        || !matches!(instance.observed, ObservedState::Running { .. })
    {
        return Ok(true);
    }

    let Some(workload) = get_owner(connection, id)? else {
        return Ok(true);
    };
    let handover_ms = workload.disruption.handover_ms;
    let Some(reason) = reason(&workload) else {
        return Ok(true);
    };
    // Nobody there can answer.
    if handover_ms == 0 || failure::unavailable(connection, instance.worker)?.is_some() {
        return Ok(true);
    }

    if let Some(handover) = instance.handover {
        return Ok(handover.over(now));
    }

    instance.handover = Some(Handover {
        reason,
        deadline_at: now.after(handover_ms),
        answered: false,
    });
    update_instance(connection, &instance, now)?;
    Ok(false)
}

impl ControllerStore {
    // Stops a replica for its workload, once it has handed over; `None` while
    // it may still answer.
    pub fn stop_replica(
        &mut self,
        instance: InstanceId,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<Option<Operation>> {
        let tx = self.connection.write()?;
        if !gate(&tx, instance, now, |workload| reason(workload, request))? {
            tx.commit()?;
            return Ok(None);
        }

        let operation = cleanup_request(&tx, instance, request, OperationKind::Stop, now)?;
        tx.commit()?;
        Ok(Some(operation))
    }

    // Whether a replica may be stopped for `reason` now, as `stop_replica`
    // decides for the stops of its workload.
    pub fn hand_over(
        &mut self,
        id: InstanceId,
        reason: StopReason,
        now: UnixMillis,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let over = gate(&tx, id, now, |_| Some(reason))?;
        tx.commit()?;
        Ok(over)
    }

    // The answer of `attempt` to the stop it was told of: the stop goes on.
    pub fn answer_handover(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        now: UnixMillis,
    ) -> Result<Handover> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        if instance.attempt != attempt {
            return Err(StoreError::conflict(
                "the attempt is no longer the instance's",
            ));
        }

        let Some(handover) = instance.handover.as_mut() else {
            return Err(StoreError::conflict("Capsid is not stopping the sandbox"));
        };
        handover.answered = true;
        let answered = *handover;
        update_instance(&tx, &instance, now)?;
        tx.commit()?;
        Ok(answered)
    }
}

#[cfg(test)]
mod tests;
