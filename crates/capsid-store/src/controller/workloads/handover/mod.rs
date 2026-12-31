// A replica that Capsid will stop first gives its shards to others. If its
// workload sets `handover_ms`, it hears of the stop after that, and the stop
// waits until its attempt answers. Each of both has a limit.

use std::time::Instant;

use capsid_core::units::SECOND_MS;
use capsid_database::{Result, StoreError};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, ObservedState, Operation, OperationKind,
    RequestId,
    time::UnixMillis,
    workload::{Handover, HandoverStage, State, StopReason, Workload},
};
use rusqlite::Connection;

use crate::controller::{
    ControllerStore, failure,
    instances::{self, update_instance},
    ledgers,
    workloads::{cleanup_request, get_owner},
};

// How long others have to take the shards of a replica whose workload sets no
// `handover_ms`.
const SHARDS_MS: u64 = 30 * SECOND_MS;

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

// What a stop of `instance` waits for next, if for anything.
fn next(
    connection: &Connection,
    instance: &Instance,
    handover_ms: u64,
    now: UnixMillis,
) -> Result<Option<(HandoverStage, UnixMillis)>> {
    if let Some(handover) = instance.handover {
        let waits = !handover.deadline_at.reached_by(now)
            && match handover.stage {
                HandoverStage::Shards => ledgers::has_shards(connection, instance.id)?,
                HandoverStage::Told => true,
                HandoverStage::Answered => false,
            };
        if waits {
            return Ok(Some((handover.stage, handover.deadline_at)));
        }

        if handover.stage != HandoverStage::Shards {
            return Ok(None);
        }
    } else if ledgers::has_shards(connection, instance.id)? {
        let ms = if handover_ms == 0 {
            SHARDS_MS
        } else {
            handover_ms
        };
        return Ok(Some((HandoverStage::Shards, now.after(ms))));
    }
    Ok((handover_ms > 0).then(|| (HandoverStage::Told, now.after(handover_ms))))
}

// Whether a stop of `id` may go on, for the reason `reason` gives of its
// workload. While it may not, the instance records what it waits for, of which
// its worker tells the program.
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
    let Some(reason) = reason(&workload) else {
        return Ok(true);
    };
    // Nobody there can answer.
    if failure::unavailable(connection, instance.worker)?.is_some() {
        return Ok(true);
    }

    let handover_ms = workload.disruption.handover_ms;
    let Some((stage, deadline_at)) = next(connection, &instance, handover_ms, now)? else {
        return Ok(true);
    };
    record(connection, &mut instance, reason, stage, deadline_at, now)?;
    Ok(false)
}

fn record(
    connection: &Connection,
    instance: &mut Instance,
    reason: StopReason,
    stage: HandoverStage,
    deadline_at: UnixMillis,
    now: UnixMillis,
) -> Result<()> {
    let handover = Some(Handover {
        reason: instance.handover.map_or(reason, |begun| begun.reason),
        stage,
        deadline_at,
    });
    if instance.handover != handover {
        instance.handover = handover;
        update_instance(connection, instance, now)?;
    }
    Ok(())
}

// Lets a replica keep its shards after all, since the update that was to
// replace it failed.
pub(crate) fn cancel(connection: &Connection, id: InstanceId, now: UnixMillis) -> Result<()> {
    let mut instance = instances::find(connection, id)?;
    if instance
        .handover
        .take_if(|handover| handover.stage == HandoverStage::Shards)
        .is_some()
    {
        update_instance(connection, &instance, now)?;
    }
    Ok(())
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

    // Whether `candidate`, which serves, has the shards of the replica `old` that
    // it replaces in an update. It asks for them first, unless its time to is
    // over.
    pub fn takes_shards(
        &mut self,
        old: InstanceId,
        candidate: &Instance,
        expired: bool,
        now: UnixMillis,
    ) -> Result<bool> {
        let commits = self.commits();
        let tx = self.connection.write()?;
        let mut old = instances::find(&tx, old)?;
        if old.handover.is_none() && !expired {
            let unasked = candidate
                .spec
                .ledgers
                .iter()
                .filter(|binding| binding.assign)
                .filter_map(|binding| binding.ledger)
                .any(|ledger| {
                    let asker = (candidate.attempt, ledger);
                    commits.loads().asked(asker, Instant::now()).is_none()
                });
            if unasked {
                return Ok(false);
            }
        }

        let Some((HandoverStage::Shards, deadline_at)) = next(&tx, &old, 0, now)? else {
            return Ok(true);
        };
        let stage = HandoverStage::Shards;
        record(&tx, &mut old, StopReason::Update, stage, deadline_at, now)?;
        tx.commit()?;
        Ok(false)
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

        let Some(handover) = instance
            .handover
            .as_mut()
            .filter(|handover| handover.stage != HandoverStage::Shards)
        else {
            return Err(StoreError::conflict("Capsid is not stopping the sandbox"));
        };
        handover.stage = HandoverStage::Answered;
        let answered = *handover;
        update_instance(&tx, &instance, now)?;
        tx.commit()?;
        Ok(answered)
    }
}

#[cfg(test)]
mod tests;
