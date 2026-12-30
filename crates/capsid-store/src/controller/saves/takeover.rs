use capsid_database::{Result, StoreError};
use capsid_model::{
    DesiredState, Instance, InstanceId, ObservedState, OperationKind, RequestId, StartupStage,
    checkpoint::{self, Checkpoint},
    relocation::{Relocation, State, VolumeMove},
    restart::Origin,
    standby::{Save, Standby},
    time::UnixMillis,
};
use capsid_placement::Candidate;
use rusqlite::Connection;

use crate::controller::{
    ControllerStore, checkpoints,
    dispatch::{departures, terminated},
    failure,
    instances::{self, request_in_transaction, update_instance},
    placement,
    relocations::{self, steps},
    saves::{self, list_saved},
    sleep::standby,
    volumes::{self, references::wanted_elsewhere, spares},
    workloads::{self, moves},
};

const UNREACHABLE: &str = "its worker can't be reached";

// The save that a sandbox goes on from next.
fn untried(instance: &Instance) -> Option<Save> {
    instance
        .saves
        .latest
        .filter(|save| instance.saves.restored != Some(save.checkpoint))
}

// Whether a save on another worker takes the place of a sandbox whose own worker
// is gone. One that sleeps waits for that worker, which has what it sleeps in,
// until the worker is lost for good.
pub(crate) fn covered(connection: &Connection, instance: &Instance) -> Result<bool> {
    let saved = untried(instance).is_some_and(|save| save.node != instance.worker);
    Ok(saved
        && instance.desired != DesiredState::Absent
        && (!instance.asleep()
            || failure::lost(connection, instance.worker)?
            || relocations::moving(connection, instance.id)?.is_some_and(|record| record.wake)))
}

// Whether an attempt whose worker the leader can't reach is over: its lease has
// run out since, and its supervisor paused it.
pub(crate) fn lapsed(connection: &Connection, instance: &Instance) -> Result<bool> {
    Ok(instance.spec.standby == Standby::Always && failure::silent(connection, instance.worker)?)
}

// Takes an attempt that is over, though no worker says so, for one that failed.
pub(crate) fn write_off(
    connection: &Connection,
    instance: &mut Instance,
    now: UnixMillis,
) -> Result<()> {
    instance.desired = DesiredState::Stopped;
    instance.observed = ObservedState::Failed {
        stage: StartupStage::Application,
        category: None,
        reason: UNREACHABLE.to_owned(),
    };
    update_instance(connection, instance, now)
}

// Ends what the sandbox was about to do on its old worker: a move that has not
// taken it away, and a sleep.
fn cancel_pending(connection: &Connection, instance: &mut Instance, now: UnixMillis) -> Result<()> {
    if let Some(record) = relocations::moving(connection, instance.id)? {
        steps::give_up(
            connection,
            &record,
            &format!("{UNREACHABLE}; it resumes from a save"),
            now,
        )?;
    }

    saves::give_way(connection, instance)?;
    if let Some(checkpoint) = instance.sleep.as_ref().map(|sleep| sleep.checkpoint) {
        standby::discard(connection, instance, now)?;
        checkpoints::drop_sleep(connection, checkpoint)?;
        instance.sleep = None;
    }
    Ok(())
}

impl ControllerStore {
    // Whether the sandbox goes on from a save, and not by its restart policy.
    pub fn resumes_saved(&self, instance: &Instance) -> Result<bool> {
        let ended = instance.saves.resuming
            || matches!(instance.observed, ObservedState::Interrupted { .. })
            || (instance.desired == DesiredState::Running
                && matches!(instance.observed, ObservedState::Unknown { .. }));
        if ended && untried(instance).is_some() {
            return Ok(true);
        }
        Ok(
            failure::unavailable(&self.connection, instance.worker)?.is_some()
                && covered(&self.connection, instance)?,
        )
    }

    // The sandboxes that ended without their doing, as when their host
    // restarted, or whose worker is gone, and that have a save to go on from.
    pub fn interrupted(&self) -> Result<Vec<Instance>> {
        let mut interrupted = Vec::new();
        for instance in list_saved(&self.connection)? {
            let moves_on = relocations::moving(&self.connection, instance.id)?
                .map(|record| self.moves_on(&record))
                .transpose()?
                .unwrap_or(false);
            if !moves_on && self.resumes_saved(&instance)? {
                interrupted.push(instance);
            }
        }
        Ok(interrupted)
    }

    // Whether a move no longer needs the worker that the sandbox leaves, or
    // brings it back.
    fn moves_on(&self, record: &Relocation) -> Result<bool> {
        match record.state {
            State::Landing | State::Returning { .. } => Ok(true),
            State::Copying => match self.relocation_copied(record) {
                Err(error) if !error.is_infrastructure() => Ok(false),
                copied => copied,
            },
            _ => Ok(false),
        }
    }

    // Takes the next step of such a sandbox: on its own worker if that is there,
    // or on the one that has its save.
    pub fn resume_saved(
        &mut self,
        id: InstanceId,
        candidates: &[Candidate],
        now: UnixMillis,
    ) -> Result<()> {
        let instance = instances::find(&self.connection, id)?;
        let save =
            untried(&instance).ok_or_else(|| StoreError::conflict("the sandbox has no save"))?;
        if failure::unavailable(&self.connection, instance.worker)?.is_some() {
            for mount in &instance.spec.mounts {
                if wanted_elsewhere(&self.connection, mount.volume, Some(id))? {
                    return Err(StoreError::conflict(format!(
                        "something else uses volume {}",
                        volumes::find(&self.connection, mount.volume)?.spec.name
                    )));
                }
            }

            if !lapsed(&self.connection, &instance)? {
                return Err(StoreError::busy(
                    "the sandbox may still run on its worker for a few seconds",
                ));
            }

            self.place_relocation(&instance, Some(save.node), true, candidates, now)?;
            return self.take_over(id, save, now);
        }
        self.restore_here(id, save, candidates, now)
    }

    fn restore_here(
        &mut self,
        id: InstanceId,
        save: Save,
        candidates: &[Candidate],
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        if !instance.saves.resuming {
            saves::give_way(&tx, &mut instance)?;
            instance.saves.resuming = true;
            update_instance(&tx, &instance, now)?;
            request_in_transaction(
                &tx,
                self.home,
                id,
                RequestId::internal(),
                OperationKind::Stop,
                Origin::Rollout,
                now,
            )?;
            return tx.commit();
        }

        if !instance.observed.ended() || !terminated(&tx, &instance)? {
            return Ok(());
        }

        placement::admit_restart(&tx, &instance, candidates, now)?;
        placement::admit_node(&tx, instance.worker)?;
        instance.saves.resuming = false;
        instance.saves.restored = Some(save.checkpoint);
        instance.saves.due_at = None;
        instance.saves.error = None;
        update_instance(&tx, &instance, now)?;
        let record = checkpoints::find(&tx, save.checkpoint)?;
        checkpoints::restore_in(
            &tx,
            self.home,
            record,
            RequestId::internal(),
            Origin::Rollout,
            now,
        )?;
        tx.commit()
    }

    // Starts the sandbox from its save on the worker that has a copy, as a move
    // that lands. That the old worker is unavailable is read in the transaction
    // that commits this, and no lease is renewed for a worker that is missed, so
    // the attempt there no longer runs.
    fn take_over(&mut self, id: InstanceId, save: Save, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        let loss = failure::unavailable(&tx, instance.worker)?
            .ok_or_else(|| StoreError::busy("the sandbox's worker is back"))?;
        let checkpoint = checkpoints::find(&tx, save.checkpoint)?;
        let whole = checkpoint
            .copy
            .as_ref()
            .is_some_and(|copy| copy.node == save.node && copy.whole);
        if !matches!(checkpoint.state, checkpoint::State::Ready) || !whole {
            return Err(StoreError::conflict("the sandbox's save is gone"));
        }

        if let Some(workload) = workloads::get_owner(&tx, id)? {
            moves::check_bound(&workload, id)?;
        }

        cancel_pending(&tx, &mut instance, now)?;
        write_off(&tx, &mut instance, now)?;
        let volumes = spares_of(&tx, &instance, &checkpoint, save, now)?;
        let mut record = relocations::insert_relocation(
            &tx,
            &instance,
            RequestId::internal(),
            Some(save.node),
            Some(loss.incident),
        )?;
        record.checkpoint = Some(save.checkpoint);
        record.volumes = volumes;
        record.wake = true;
        record.saved_at = Some(save.taken_at);
        record.state = State::Landing;

        let mut instance = departures::take_over(&tx, id, save.node, now)?;
        steps::change_over(&tx, &record, &mut instance, false, now)?;
        instance.saves.resuming = false;
        instance.saves.restored = Some(save.checkpoint);
        instance.saves.due_at = Some(now);
        instance.saves.error = None;
        update_instance(&tx, &instance, now)?;
        checkpoints::restore_filling(&tx, self.home, checkpoint, record.request_id, now)?;
        relocations::update_relocation(&tx, &record)?;
        tx.commit()
    }
}

// New volumes on the save's worker, which the restore fills from it.
fn spares_of(
    connection: &Connection,
    instance: &Instance,
    checkpoint: &Checkpoint,
    save: Save,
    now: UnixMillis,
) -> Result<Vec<VolumeMove>> {
    let mut moves = Vec::with_capacity(instance.spec.mounts.len());
    for (index, mount) in (0..).zip(&instance.spec.mounts) {
        let request_id = RequestId::internal();
        let old = volumes::find(connection, mount.volume)?;
        let spare = spares::from_checkpoint(
            connection,
            &old,
            request_id,
            save.node,
            checkpoint.id,
            index,
            now,
        )?;
        moves.push(VolumeMove {
            from: old.id,
            request_id,
            to: Some(spare.id),
            restored: None,
        });
    }
    Ok(moves)
}
