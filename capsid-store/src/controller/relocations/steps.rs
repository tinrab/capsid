use std::{slice, time::Instant};

use capsid_core::units::mib;
use capsid_database::{Result, StoreError};
use capsid_model::{
    CheckpointId, DesiredState, Instance, InstanceId, NodeId, OperationKind, ProjectId, RequestId,
    VolumeId,
    checkpoint::{self, Checkpoint},
    drain::Mode,
    relocation::{Relocation, State, VolumeMove},
    restart::Origin,
    time::UnixMillis,
    volume,
};
use capsid_placement::{Candidate, node::Capability};
use rusqlite::Connection;

use crate::controller::{
    ControllerStore, checkpoints,
    dispatch::{departures, terminated},
    drain, failure,
    instances::{self, request_in_transaction, update_instance},
    placement,
    relocations::{find, moving, under_way, update_relocation},
    restarts::start_again,
    saves::{
        self,
        takeover::{lapsed, write_off},
    },
    sleep::{lifetime_ended, standby, wake_request},
    volumes::{self, references, spares},
    workloads::{self, moves},
};

const REMOVED: &str = "the sandbox was removed";

// The volumes that travel as copies. Those restored from backups took the place
// of the lost ones already.
fn copied_volumes(record: &Relocation) -> Result<Vec<(VolumeId, VolumeId)>> {
    record
        .volumes
        .iter()
        .filter(|volume| volume.restored.is_none())
        .map(|volume| {
            let to = volume
                .to
                .ok_or_else(|| StoreError::conflict("a volume of the sandbox has no copy"))?;
            Ok((volume.from, to))
        })
        .collect()
}

fn target(record: &Relocation) -> Result<NodeId> {
    record
        .node
        .ok_or_else(|| StoreError::corrupt("a move past its placement names no worker"))
}

// The record, if nothing changed it since `expected` was read.
fn unchanged(connection: &Connection, expected: &Relocation) -> Result<Relocation> {
    let record = find(connection, expected.id)?;
    if record != *expected {
        return Err(StoreError::busy("the move advanced meanwhile"));
    }
    Ok(Relocation {
        blocked: None,
        ..record
    })
}

// Puts the copies of the volumes in the place of the originals, or `back`, in
// the instance and in the revisions of its service.
pub(crate) fn change_over(
    connection: &Connection,
    record: &Relocation,
    instance: &mut Instance,
    back: bool,
    now: UnixMillis,
) -> Result<()> {
    let mut copied = copied_volumes(record)?;
    let mut all: Vec<_> = record
        .volumes
        .iter()
        .filter_map(|volume| Some((volume.from, volume.to?)))
        .collect();
    if back {
        for pair in copied.iter_mut().chain(&mut all) {
            *pair = (pair.1, pair.0);
        }
    }

    spares::swap(connection, instance, &copied, now)?;
    if let Some(workload) = record.workload {
        moves::remap_mounts(connection, workload, &all)?;
    }
    Ok(())
}

// The sandbox belongs to the target for good, and the worker it left removes
// what it has.
fn land(connection: &Connection, record: &mut Relocation, now: UnixMillis) -> Result<()> {
    let left = record
        .checkpoint
        .map(|id| checkpoints::land(connection, id))
        .transpose()?;
    departures::release(connection, record.instance, left.as_ref())?;
    // What it was before the move lies behind it.
    if record.saved_at.is_none() {
        let mut instance = instances::find(connection, record.instance)?;
        saves::discard(connection, &mut instance)?;
        update_instance(connection, &instance, now)?;
    }

    for (from, _) in copied_volumes(record)? {
        spares::discard(connection, from, now)?;
    }

    record.state = State::Moved;
    Ok(())
}

// The checkpoint of a move, if the target has all of it.
fn whole_copy(connection: &Connection, record: &Relocation) -> Result<Option<CheckpointId>> {
    let Some(id) = record.checkpoint else {
        return Ok(None);
    };
    let copy = checkpoints::find(connection, id)?.copy;
    Ok(copy.is_some_and(|copy| copy.whole).then_some(id))
}

// Gives up the copies on the target worker.
fn discard_copies(connection: &Connection, record: &Relocation, now: UnixMillis) -> Result<()> {
    for id in record
        .volumes
        .iter()
        .flat_map(|volume| [Some(volume.from), volume.to])
        .flatten()
    {
        spares::discard(connection, id, now)?;
    }

    // A save stays what the sandbox may go on from.
    if let Some(id) = record.checkpoint
        && record.saved_at.is_none()
    {
        checkpoints::copy_to(connection, id, None)?;
    }
    Ok(())
}

// Ends a move that hasn't taken the sandbox away.
pub(crate) fn give_up(
    connection: &Connection,
    record: &Relocation,
    reason: &str,
    now: UnixMillis,
) -> Result<()> {
    discard_copies(connection, record, now)?;
    update_relocation(
        connection,
        &Relocation {
            state: State::Failed {
                reason: reason.to_owned(),
            },
            blocked: None,
            ..record.clone()
        },
    )
}

// Starts the sandbox on the worker it is on now, from its memory if it brought
// that along.
fn start(
    connection: &Connection,
    home: Option<ProjectId>,
    record: &Relocation,
    instance: &Instance,
    candidates: &[Candidate],
    now: UnixMillis,
) -> Result<()> {
    let Some(checkpoint) = record.checkpoint else {
        let request = RequestId::derived(record.request_id, "start");
        return start_again(
            connection,
            instance,
            candidates,
            request,
            Origin::Rollout,
            now,
        );
    };
    let checkpoint = checkpoints::find(connection, checkpoint)?;
    placement::admit_restart(connection, instance, candidates, now)?;
    placement::admit_node(connection, instance.worker)?;
    let request = wake_request(&checkpoint);
    checkpoints::restore_in(connection, home, checkpoint, request, Origin::Rollout, now)?;
    Ok(())
}

// Runs the sandbox again where it was before the move.
fn resume(
    connection: &Connection,
    home: Option<ProjectId>,
    record: &Relocation,
    instance: &Instance,
    now: UnixMillis,
) -> Result<()> {
    if !record.wake || lifetime_ended(instance, now) || failure::lost(connection, instance.worker)?
    {
        return Ok(());
    }

    let request = RequestId::derived(record.request_id, "return");
    let resumable = checkpoints::resumable(connection, instance)?
        .filter(|checkpoint| matches!(checkpoint.state, checkpoint::State::Ready));
    match resumable {
        Some(checkpoint) => {
            checkpoints::restore_in(connection, home, checkpoint, request, Origin::Rollout, now)?;
        }
        None => {
            request_in_transaction(
                connection,
                home,
                instance.id,
                request,
                OperationKind::Start,
                Origin::Rollout,
                now,
            )?;
        }
    }
    Ok(())
}

impl ControllerStore {
    // Whether the sandbox is on its way to another worker, so that nobody else
    // may start, stop, or remove it.
    pub(crate) fn check_still(&self, id: InstanceId) -> Result<()> {
        if under_way(&self.connection, id)?.is_some() {
            return Err(StoreError::busy(
                "the sandbox is moving to another worker; try again once it has",
            ));
        }
        Ok(())
    }

    // The move that is to take the sandbox away, or takes it already.
    pub fn moving(&self, id: InstanceId) -> Result<Option<Relocation>> {
        moving(&self.connection, id)
    }

    // The checkpoint that a sandbox at rest goes on from.
    pub fn get_resumable_checkpoint(&self, instance: &Instance) -> Result<Option<Checkpoint>> {
        if instance.desired != DesiredState::Stopped {
            return Ok(None);
        }
        checkpoints::resumable(&self.connection, instance)
    }

    // Whether the drain or the loss that asked for a move still calls for it.
    pub fn relocation_wanted(&self, record: &Relocation) -> Result<bool> {
        let Some(cause) = record.cause else {
            return Ok(true);
        };
        let drains = drain::get_policy(&self.connection, record.from)?.is_some_and(|policy| {
            policy.request_id == cause && matches!(policy.mode, Mode::Draining { .. })
        });
        Ok(drains || failure::lost(&self.connection, record.from)?)
    }

    // Whether another sandbox leaves the same worker for the same reason. They go
    // one at a time, so that each is away for as short as it can be, but one
    // that somebody waits for doesn't queue.
    pub fn relocation_queued(&self, record: &Relocation) -> Result<bool> {
        Ok(record.cause.is_some()
            && !record.wake
            && self.list_active_relocations()?.iter().any(|other| {
                other.from == record.from
                    && other.cause == record.cause
                    && other.state != State::Placing
            }))
    }

    // What a running sandbox has beyond the memory that it reserves.
    fn held_mib(&self, instance: &Instance) -> u64 {
        self.commits()
            .loads()
            .usage(instance.worker, instance.attempt, Instant::now())
            .map_or(0, |usage| {
                let used = mib(usage.memory_mib.into());
                instance.spec.resources.filled_memory_mib(used)
            })
    }

    // The worker among `candidates` that a sandbox moves to, which is that of its
    // standby if it can be. One that will run there needs its memory, and one
    // that stays asleep only disk.
    pub fn place_relocation(
        &self,
        instance: &Instance,
        named: Option<NodeId>,
        awake: bool,
        candidates: &[Candidate],
        now: UnixMillis,
    ) -> Result<NodeId> {
        let clearing = departures::clearing(&self.connection, instance.id)?;
        let held_mib = self.held_mib(instance);
        let mut size_mib = 0;
        for mount in &instance.spec.mounts {
            size_mib += self.find_volume(mount.volume)?.spec.size_mib;
        }

        let standby = instance
            .sleep
            .as_ref()
            .and_then(|sleep| sleep.standby.as_ref())
            .map(|standby| standby.node);
        let mut prepared = None;
        let mut able = Vec::new();
        let mut waiting = None;
        for candidate in candidates {
            let node = candidate.node;
            if node == instance.worker
                || named.is_some_and(|named| named != node)
                || !candidate.report.has(Capability::Execution)
                || size_mib > 0 && !candidate.report.has(Capability::Volumes)
                || drain::draining(&self.connection, node)?.is_some()
            {
                continue;
            }

            if clearing.contains(&node) {
                waiting = Some(StoreError::busy(format!(
                    "worker {node} still removes what the sandbox left there"
                )));
                continue;
            }

            if standby == Some(node) {
                prepared = Some(candidate);
                continue;
            }

            if size_mib > 0
                && let Err(error) = self.admit_volume(node, &candidate.report, size_mib)
            {
                waiting = Some(error);
                continue;
            }

            able.push(candidate.clone());
        }

        // The volumes are there already.
        if let Some(candidate) = prepared {
            let candidates = slice::from_ref(candidate);
            match placement::admit_move(
                &self.connection,
                instance,
                held_mib,
                0,
                awake,
                candidates,
                now,
            ) {
                Err(error) if !error.is_infrastructure() => waiting = Some(error),
                placed => return placed,
            }
        }

        if !able.is_empty() {
            // The worker that keeps its saves, if it can be.
            let saved = instance.saves.latest.map(|save| save.node);
            if let Some(candidate) = able.iter().find(|other| Some(other.node) == saved) {
                let candidates = slice::from_ref(candidate);
                match placement::admit_move(
                    &self.connection,
                    instance,
                    held_mib,
                    size_mib,
                    awake,
                    candidates,
                    now,
                ) {
                    Err(error) if !error.is_infrastructure() => {}
                    placed => return placed,
                }
            }
            return placement::admit_move(
                &self.connection,
                instance,
                held_mib,
                size_mib,
                awake,
                &able,
                now,
            );
        }

        Err(waiting.unwrap_or_else(|| match named {
            Some(node) => StoreError::conflict(format!(
                "worker {node} is not online or can't run this sandbox"
            )),
            None => StoreError::busy("no other online worker can run this sandbox now"),
        }))
    }

    // Stops a sandbox that can't take its memory along.
    pub fn stop_for_relocation(&mut self, record: &Relocation, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        request_in_transaction(
            &tx,
            self.home,
            record.instance,
            RequestId::derived(record.request_id, "stop"),
            OperationKind::Stop,
            Origin::Rollout,
            now,
        )?;
        tx.commit()
    }

    // Has the target worker copy the checkpoint and the volumes.
    pub fn copy_for_relocation(
        &mut self,
        expected: &Relocation,
        now: UnixMillis,
    ) -> Result<Relocation> {
        let node = target(expected)?;
        // It may be of no more use since the last sweep.
        self.advance_standby(&instances::find(&self.connection, expected.instance)?, now)?;
        if let Some(record) = self.claim_standby(expected, node, now)? {
            return Ok(record);
        }

        let tx = self.connection.write()?;
        let mut record = unchanged(&tx, expected)?;
        if let Some(id) = record.checkpoint {
            checkpoints::copy_to(&tx, id, Some(node))?;
        }

        for volume in &mut record.volumes {
            let old = volumes::find(&tx, volume.from)?;
            if volume.to.is_some() || old.state != volume::State::Ready {
                continue;
            }

            if old.moving.is_some() {
                return Err(StoreError::busy(format!(
                    "volume {} is still being copied elsewhere",
                    old.spec.name
                )));
            }

            if !references::movable(&tx, &old, Some(record.instance))? {
                return Err(StoreError::conflict(format!(
                    "something else uses volume {}",
                    old.spec.name
                )));
            }

            volume.to = Some(spares::prepare(&tx, old, volume.request_id, node, now)?.id);
        }

        update_relocation(&tx, &record)?;
        tx.commit()?;
        Ok(record)
    }

    // Goes on with the copies of the sandbox's standby if that is on the target
    // worker, and gives them up if it isn't. Answers the record if there was one.
    fn claim_standby(
        &mut self,
        expected: &Relocation,
        node: NodeId,
        now: UnixMillis,
    ) -> Result<Option<Relocation>> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, expected.instance)?;
        let Some(sleep) = &mut instance.sleep else {
            return Ok(None);
        };
        let Some(standby) = &sleep.standby else {
            return Ok(None);
        };
        let mut record = unchanged(&tx, expected)?;
        if standby.node == node {
            record.volumes.clone_from(&standby.volumes);
            sleep.standby = None;
        } else {
            standby::discard(&tx, &mut instance, now)?;
        }

        update_instance(&tx, &instance, now)?;
        update_relocation(&tx, &record)?;
        tx.commit()?;
        Ok(Some(record))
    }

    // Whether the target has everything it needs to take the sandbox over. One
    // without volumes that wakes there reads its memory while it runs.
    pub fn relocation_copied(&self, record: &Relocation) -> Result<bool> {
        let node = target(record)?;
        if !self.volumes_copied(&record.volumes)? {
            return Ok(false);
        }

        let Some(id) = record.checkpoint else {
            return Ok(true);
        };
        Ok(self
            .checkpoint_copied(id, node)?
            .is_some_and(|whole| whole || record.wake && record.volumes.is_empty()))
    }

    // Whether the copies of volumes are there.
    pub(crate) fn volumes_copied(&self, volumes: &[VolumeMove]) -> Result<bool> {
        for volume in volumes {
            let Some(to) = volume.to else {
                return Ok(false);
            };
            match self.find_volume(to)?.state {
                volume::State::Ready => {}
                volume::State::Creating => return Ok(false),
                volume::State::Failed { reason } => {
                    return Err(StoreError::conflict(format!(
                        "a volume was not copied: {reason}"
                    )));
                }
                _ => return Err(StoreError::conflict("a copied volume was removed")),
            }

            // The old allocation names the new one until the controllers have
            // their copy, and of one filled from a backup, until the sandbox
            // mounts it.
            if self
                .find_volume(volume.from)?
                .moving
                .is_some_and(|moving| moving.to == to)
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    // Whether `node` has all of a checkpoint, or `None` if it copies none.
    pub(crate) fn checkpoint_copied(&self, id: CheckpointId, node: NodeId) -> Result<Option<bool>> {
        let checkpoint = self.find_checkpoint(id)?;
        if !matches!(checkpoint.state, checkpoint::State::Ready) {
            return Err(StoreError::conflict("the sandbox's checkpoint is gone"));
        }
        Ok(checkpoint
            .copy
            .filter(|copy| copy.node == node)
            .map(|copy| copy.whole))
    }

    // Gives the sandbox and its volumes to the target worker, in one
    // transaction with its start there, or with its landing if it stays asleep.
    pub fn hand_over_relocation(
        &mut self,
        expected: &Relocation,
        candidates: &[Candidate],
        now: UnixMillis,
    ) -> Result<Relocation> {
        let node = target(expected)?;
        let tx = self.connection.write()?;
        let mut record = unchanged(&tx, expected)?;
        for (from, _) in copied_volumes(&record)? {
            if !references::unshared(&tx, from, Some(record.instance))? {
                return Err(StoreError::conflict(format!(
                    "something else uses volume {} now",
                    volumes::find(&tx, from)?.spec.name
                )));
            }
        }

        if let Some(workload) = workloads::get_owner(&tx, record.instance)? {
            moves::check_bound(&workload, record.instance)?;
        }

        let mut instance = departures::hand_over(&tx, record.instance, node, now)?;
        change_over(&tx, &record, &mut instance, false, now)?;
        // A sandbox pinned to its old worker is pinned to the one it moves to.
        if instance.spec.placement.node.is_some() {
            instance.spec.placement.node = Some(node);
        }

        update_instance(&tx, &instance, now)?;
        if record.wake {
            start(&tx, self.home, &record, &instance, candidates, now).map_err(|error| {
                if error.is_busy() {
                    StoreError::conflict(format!("worker {node} can't start it any more"))
                        .with_source(error)
                } else {
                    error
                }
            })?;
            record.state = State::Landing;
        } else {
            land(&tx, &mut record, now)?;
        }

        update_relocation(&tx, &record)?;
        tx.commit()?;
        Ok(record)
    }

    // Whether the worker a sandbox was to land on is gone, while the one it left
    // can take it back.
    pub fn stranded(&self, record: &Relocation, instance: &Instance) -> Result<bool> {
        Ok(lapsed(&self.connection, instance)?
            && failure::unavailable(&self.connection, record.from)?.is_none())
    }

    // Ends the move of a sandbox that runs on the target, once that has all of
    // its memory. Answers whether it has.
    pub fn land_relocation(
        &mut self,
        expected: &Relocation,
        now: UnixMillis,
    ) -> Result<Option<Relocation>> {
        if let Some(id) = expected.checkpoint {
            let checkpoint = self.find_checkpoint(id)?;
            if checkpoint.state.busy() || !checkpoint.copy.is_some_and(|copy| copy.whole) {
                return Ok(None);
            }
        }

        let tx = self.connection.write()?;
        let mut record = unchanged(&tx, expected)?;
        land(&tx, &mut record, now)?;
        update_relocation(&tx, &record)?;
        tx.commit()?;
        Ok(Some(record))
    }

    // Brings a sandbox whose move failed back to where it was, and runs it there
    // if it ran. Answers the ended move once that is done.
    pub fn return_relocation(
        &mut self,
        expected: &Relocation,
        reason: &str,
        now: UnixMillis,
    ) -> Result<Option<Relocation>> {
        let tx = self.connection.write()?;
        let mut record = unchanged(&tx, expected)?;
        let mut instance = instances::find(&tx, record.instance)?;
        if instance.desired == DesiredState::Running && instance.worker == record.from {
            // It never stopped, or the capture that failed let it go on.
            discard_copies(&tx, &record, now)?;
            record.state = State::Failed {
                reason: reason.to_owned(),
            };
            update_relocation(&tx, &record)?;
            tx.commit()?;
            return Ok(Some(record));
        }

        // The worker that was to run it is gone too, and can't say how it went.
        if lapsed(&tx, &instance)? {
            if let Some(id) = record.checkpoint {
                checkpoints::interrupt_restore(&tx, id)?;
            }

            write_off(&tx, &mut instance, now)?;
        }

        // The capture or the restore that failed settles first.
        if let Some(id) = record.checkpoint
            && checkpoints::find(&tx, id)?.state.busy()
        {
            return Ok(None);
        }

        if instance.desired == DesiredState::Running {
            request_in_transaction(
                &tx,
                self.home,
                instance.id,
                RequestId::derived(record.request_id, "return-stop"),
                OperationKind::Stop,
                Origin::Rollout,
                now,
            )?;
            tx.commit()?;
            return Ok(None);
        }

        if instance.desired != DesiredState::Stopped
            || !instance.observed.ended()
            || (!terminated(&tx, &instance)? && !lapsed(&tx, &instance)?)
        {
            return Ok(None);
        }

        if instance.worker != record.from {
            if departures::origin(&tx, instance.id)?.is_some() {
                change_over(&tx, &record, &mut instance, true, now)?;
                instance = departures::hand_back(&tx, instance.id, now)?;
            } else if let Some(id) = whole_copy(&tx, &record)? {
                // The worker it left is gone, and with it the way back.
                checkpoints::land(&tx, id)?;
            }
        }

        if instance.worker == record.from {
            discard_copies(&tx, &record, now)?;
            resume(&tx, self.home, &record, &instance, now)?;
        }

        record.state = State::Failed {
            reason: reason.to_owned(),
        };
        update_relocation(&tx, &record)?;
        tx.commit()?;
        Ok(Some(record))
    }

    // Ends the move of a sandbox that was removed on the way.
    pub fn abandon_relocation(
        &mut self,
        expected: &Relocation,
        now: UnixMillis,
    ) -> Result<Relocation> {
        let tx = self.connection.write()?;
        let mut record = unchanged(&tx, expected)?;
        discard_copies(&tx, &record, now)?;
        departures::release(&tx, record.instance, None)?;
        record.state = State::Failed {
            reason: REMOVED.to_owned(),
        };
        update_relocation(&tx, &record)?;
        tx.commit()?;
        Ok(record)
    }
}
