use std::collections::BTreeMap;

use capsid_cluster_registry::placement::{
    placement_candidates, require_worker, restore_candidates,
};
use capsid_controller::Context;
use capsid_core::{ErrorReport, units::mib};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, Instance, NodeId, ObservedState, RequestId, SleepReason,
    checkpoint::{self, Checkpoint, Compatibility},
    image::RuntimeImage,
    load::PreparedImage,
    relocation::{Relocation, Restored, State, VolumeMove},
    time::UnixMillis,
    volume::{self, Volume, backup::RestoreRequest},
    workload::StopReason,
};
use capsid_placement::{Candidate, node::Capability};
use capsid_protocol::reason;
use capsid_store::ControllerStore;
use capsid_volume::backup as volume_backup;

// The state a move takes after a step fails: before it has found a worker,
// nothing happened to the sandbox, and later it goes back to where it was.
pub(crate) fn fail(state: State, error: &Error) -> State {
    match state {
        State::Placing | State::Preparing { .. } => State::Failed {
            reason: reason::of(error),
        },
        State::Returning { reason } => State::Failed {
            reason: reason::truncate(&format!("{reason}; going back failed: {}", error.report())),
        },
        _ => State::Returning {
            reason: reason::of(error),
        },
    }
}

pub(crate) fn step(context: &mut Context<'_>, record: &mut Relocation) -> Result<()> {
    let instance = context.store.find_instance(record.instance)?;
    if instance.desired == DesiredState::Absent {
        *record = context.store.abandon_relocation(record, context.wall)?;
        return Ok(());
    }

    match record.state.clone() {
        State::Placing | State::Preparing { .. } => placing(context, record, &instance),
        State::Sleeping => sleeping(context, record, &instance),
        State::Stopping => stopping(context, record, &instance),
        State::Copying => copying(context, record, &instance),
        State::Landing => landing(context, record, &instance),
        State::Returning { reason } => {
            if let Some(returned) =
                context
                    .store
                    .return_relocation(record, &reason, context.wall)?
            {
                *record = returned;
            }
            Ok(())
        }
        State::Moved | State::Failed { .. } => Ok(()),
    }
}

fn placing(context: &mut Context<'_>, record: &mut Relocation, instance: &Instance) -> Result<()> {
    if !context.store.relocation_wanted(record)? {
        return Err(Error::conflict(
            "the worker that the sandbox was leaving takes work again",
        ));
    }

    if context.store.relocation_queued(record)? {
        return Err(Error::busy(
            "another sandbox leaves the worker before this one",
        ));
    }

    if context.store.worker_lost(instance.worker)? {
        // Nobody asked to stop it.
        record.wake = true;
        let candidates = placement_candidates(context.root, context.store)?;
        let node = context.store.place_relocation(
            instance,
            record.node,
            true,
            &candidates,
            context.wall,
        )?;
        return leave_cold(context, record, instance, node);
    }

    if let Some(checkpoint) = context.store.get_resumable_checkpoint(instance)? {
        return leave_asleep(context, record, instance, &checkpoint);
    }

    if instance.sleep.is_some() {
        return Err(Error::busy("the sandbox is falling asleep or waking"));
    }

    if instance.desired != DesiredState::Running
        || !matches!(instance.observed, ObservedState::Running { .. })
    {
        return Err(Error::conflict("the sandbox is not running any more"));
    }

    record.wake = true;
    // One that can't take its memory along, for want of a worker that could
    // restore it, starts with its volumes elsewhere.
    let (candidates, with_memory) = match capturing_candidates(context, instance) {
        Err(error) if error.is_infrastructure() || instance.spec.mounts.is_empty() => {
            return Err(error);
        }
        Err(_) => (placement_candidates(context.root, context.store)?, false),
        Ok(candidates) => (candidates, true),
    };
    let Some(node) = ready_worker(context, record, instance, &candidates)? else {
        return Ok(());
    };
    if with_memory {
        leave_running(context, record, instance, node)
    } else {
        leave_cold(context, record, instance, node)
    }
}

// The worker that a running sandbox moves to, once that has its image.
fn ready_worker(
    context: &Context<'_>,
    record: &mut Relocation,
    instance: &Instance,
    candidates: &[Candidate],
) -> Result<Option<NodeId>> {
    let place = |named| {
        context
            .store
            .place_relocation(instance, named, true, candidates, context.wall)
    };
    let State::Preparing { node } = record.state else {
        let node = place(record.node)?;
        record.state = State::Preparing { node };
        return Ok(None);
    };
    match place(Some(node)) {
        // Another one may take it.
        Err(error) if !error.is_infrastructure() => {
            record.state = State::Placing;
            return Ok(None);
        }
        placed => placed?,
    };

    let image = RuntimeImage::of(&instance.spec);
    let commits = context.store.commits();
    match commits.loads().prepared_image(node, &image, context.now) {
        Some(PreparedImage {
            failure: Some(reason),
            ..
        }) => Err(Error::conflict(format!(
            "worker {node} couldn't get the sandbox's image: {reason}"
        ))),
        Some(_) => Ok(Some(node)),
        None => Err(Error::busy(format!(
            "worker {node} is still getting the sandbox's image"
        ))),
    }
}

// One at rest needs nothing but its files copied.
fn leave_asleep(
    context: &Context<'_>,
    record: &mut Relocation,
    instance: &Instance,
    checkpoint: &Checkpoint,
) -> Result<()> {
    let node = copy_target(context, instance, checkpoint, record.node, record.wake)?;
    set_out(record, instance, node);
    record.checkpoint = Some(checkpoint.id);
    record.state = State::Copying;
    Ok(())
}

// The workers that can restore a checkpoint, other than the one that has it.
pub(crate) fn copy_candidates(
    context: &Context<'_>,
    checkpoint: &Checkpoint,
) -> Result<Vec<Candidate>> {
    let Some(manifest) = checkpoint
        .manifest
        .as_ref()
        .filter(|_| matches!(checkpoint.state, checkpoint::State::Ready))
    else {
        return Err(Error::busy("the sandbox is falling asleep"));
    };
    let mut candidates = restore_candidates(context.root, context.store, checkpoint, manifest)?;
    candidates.retain(|candidate| candidate.node != checkpoint.holder);
    if candidates.is_empty() {
        return Err(nowhere(
            context,
            checkpoint.holder,
            &manifest.compatibility,
        )?);
    }
    Ok(candidates)
}

// Says what keeps each worker but `own` from taking the memory of a sandbox
// that needs `compatibility`.
fn nowhere(context: &Context<'_>, own: NodeId, compatibility: &Compatibility) -> Result<Error> {
    let runtime = compatibility.programs.runtime();
    let mut obstacles = BTreeMap::<&str, usize>::new();
    for candidate in placement_candidates(context.root, context.store)? {
        if candidate.node != own {
            let obstacle = match candidate.report.restores(runtime) {
                None => "no runtime that restores it",
                Some(other) => compatibility
                    .obstacle(other)
                    .unwrap_or("too little room for its checkpoint"),
            };
            *obstacles.entry(obstacle).or_default() += 1;
        }
    }

    if obstacles.is_empty() {
        return Ok(Error::conflict("no other worker is online"));
    }

    let obstacles: Vec<String> = obstacles
        .into_iter()
        .map(|(obstacle, workers)| format!("{workers} with {obstacle}"))
        .collect();
    Ok(Error::conflict(format!(
        "no other online worker can restore this sandbox: {}",
        obstacles.join(", ")
    )))
}

// The worker for a sandbox at rest to go on at.
fn copy_target(
    context: &Context<'_>,
    instance: &Instance,
    checkpoint: &Checkpoint,
    named: Option<NodeId>,
    awake: bool,
) -> Result<NodeId> {
    let candidates = copy_candidates(context, checkpoint)?;
    Ok(context
        .store
        .place_relocation(instance, named, awake, &candidates, context.wall)?)
}

// Moves a sandbox at rest for somebody who waits for it, to the `named` worker
// if only that will do.
pub(crate) fn leave_to_wake(
    context: &mut Context<'_>,
    instance: &Instance,
    named: Option<NodeId>,
) -> Result<()> {
    if let Some(moving) = context.store.moving(instance.id)? {
        if let Some(blocked) = moving.blocked {
            return Err(Error::busy(blocked));
        }

        let wanted = Relocation {
            wake: true,
            ..moving.clone()
        };
        context.store.advance_relocation(&moving, &wanted)?;
        return Ok(());
    }

    // Every caller that waits asks again, so there is no record of a move
    // before there is a worker for it.
    let checkpoint = context
        .store
        .get_resumable_checkpoint(instance)?
        .ok_or_else(|| Error::busy("the sandbox is not at rest"))?;
    copy_target(context, instance, &checkpoint, named, true)?;
    let record = context.store.create_relocation(instance.id, None)?;
    let mut next = Relocation {
        wake: true,
        ..record.clone()
    };
    leave_asleep(context, &mut next, instance, &checkpoint)?;
    context.store.advance_relocation(&record, &next)?;
    Ok(())
}

// A running sandbox sleeps to take its memory along. One that can't, by what it
// is, stops instead if it has volumes, which it starts with elsewhere.
fn leave_running(
    context: &mut Context<'_>,
    record: &mut Relocation,
    instance: &Instance,
    node: NodeId,
) -> Result<()> {
    let slept = context.store.sleep_instance(
        instance.id,
        record.request_id,
        SleepReason::Moving,
        context.wall,
    );
    let sleep = match slept {
        Ok(asleep) => asleep
            .sleep
            .ok_or_else(|| Error::internal("a sandbox put to sleep has no sleep"))?,
        Err(error)
            if error.is_infrastructure()
                || error.is_temporary_refusal()
                || instance.spec.mounts.is_empty() =>
        {
            return Err(error.into());
        }
        Err(_) => return leave_cold(context, record, instance, node),
    };
    set_out(record, instance, node);
    record.checkpoint = Some(sleep.checkpoint);
    record.state = State::Sleeping;
    Ok(())
}

// Moves a running sandbox whose worker is short of memory, if another worker has
// room for all that it uses. It leaves at once, and the image follows it.
pub(crate) fn leave_for_room(context: &mut Context<'_>, instance: &Instance) -> Result<bool> {
    let placed = capturing_candidates(context, instance).and_then(|candidates| {
        Ok(context
            .store
            .place_relocation(instance, None, true, &candidates, context.wall)?)
    });
    let node = match placed {
        Err(error) if !error.is_infrastructure() => return Ok(false),
        placed => placed?,
    };

    let record = context.store.create_relocation(instance.id, None)?;
    let mut next = Relocation {
        wake: true,
        ..record.clone()
    };
    let left = leave_running(context, &mut next, instance, node);
    if let Err(error) = &left {
        next.state = fail(next.state, error);
    }

    context.store.advance_relocation(&record, &next)?;
    match left {
        Err(error) if error.is_infrastructure() => Err(error),
        left => Ok(left.is_ok()),
    }
}

fn leave_cold(
    context: &mut Context<'_>,
    record: &mut Relocation,
    instance: &Instance,
    node: NodeId,
) -> Result<()> {
    if !context.store.worker_lost(instance.worker)? {
        // A replica that hands over leaves once it answered; until then the
        // move waits where it is.
        if !context
            .store
            .hand_over(instance.id, StopReason::Move, context.wall)?
        {
            return Ok(());
        }

        context.store.stop_for_relocation(record, context.wall)?;
    }

    set_out(record, instance, node);
    record.checkpoint = None;
    record.state = State::Stopping;
    Ok(())
}

fn set_out(record: &mut Relocation, instance: &Instance, node: NodeId) {
    record.node = Some(node);
    record.volumes = instance
        .spec
        .mounts
        .iter()
        .map(|mount| VolumeMove {
            from: mount.volume,
            request_id: RequestId::new(),
            to: None,
            restored: None,
        })
        .collect();
}

// The other workers that could restore the sandbox if it were captured now.
pub(crate) fn capturing_candidates(
    context: &Context<'_>,
    instance: &Instance,
) -> Result<Vec<Candidate>> {
    let (root, store) = (context.root, &*context.store);
    let runtime = instance.spec.runtime;
    let own = require_worker(root, store, instance.worker, &[])?;
    let own = own.restores(runtime).ok_or_else(|| {
        Error::conflict(format!(
            "its worker can't save a sandbox of the {runtime} runtime"
        ))
    })?;
    let resources = &instance.spec.resources;
    let needed = mib(u64::from(resources.memory_mib) + u64::from(resources.writable_mib));
    let candidates: Vec<Candidate> = placement_candidates(root, store)?
        .into_iter()
        .filter(|candidate| {
            candidate.node != instance.worker
                && candidate.report.has(Capability::Execution)
                && candidate.report.restore.contains(own)
                && candidate.report.capacity.checkpoint_free_bytes >= needed
        })
        .collect();
    if candidates.is_empty() {
        return Err(nowhere(context, instance.worker, own)?);
    }
    Ok(candidates)
}

fn sleeping(context: &mut Context<'_>, record: &mut Relocation, instance: &Instance) -> Result<()> {
    let id = record
        .checkpoint
        .ok_or_else(|| Error::internal("a move of a sleeping sandbox has no checkpoint"))?;
    let checkpoint = context.store.find_checkpoint(id)?;
    match &checkpoint.state {
        checkpoint::State::Ready => {
            record.state = State::Copying;
            Ok(())
        }
        checkpoint::State::Failed {
            source_running: true,
            ..
        } if !instance.spec.mounts.is_empty() && instance.desired == DesiredState::Running => {
            leave_cold(context, record, instance, target(record)?)
        }
        checkpoint::State::Failed { error, .. } => Err(Error::conflict(format!(
            "the sandbox could not be captured: {error}"
        ))),
        checkpoint::State::Deleting | checkpoint::State::Deleted => {
            Err(Error::conflict("the sandbox's checkpoint was removed"))
        }
        _ => Ok(()),
    }
}

fn target(record: &Relocation) -> Result<NodeId> {
    record
        .node
        .ok_or_else(|| Error::internal("a move under way has no target worker"))
}

fn stopping(context: &Context<'_>, record: &mut Relocation, instance: &Instance) -> Result<()> {
    let stopped = instance.desired == DesiredState::Stopped && instance.observed.ended();
    if stopped && context.store.restart_ready(instance)? {
        record.state = State::Copying;
    }
    Ok(())
}

fn copying(context: &mut Context<'_>, record: &mut Relocation, instance: &Instance) -> Result<()> {
    let node = target(record)?;
    let candidates = placement_candidates(context.root, context.store)?;
    if !candidates.iter().any(|candidate| candidate.node == node)
        || context.store.worker_unavailable(node)?.is_some()
    {
        return Err(Error::conflict(format!("worker {node} went away")));
    }

    let mut lost = false;
    for volume in &mut record.volumes {
        if volume.to.is_none()
            && context.store.find_volume(volume.from)?.state == volume::State::Lost
        {
            let restored = restore_lost(
                context.root,
                context.store,
                volume,
                node,
                instance,
                context.wall,
            )?;
            volume.to = Some(restored.id);
            lost = true;
        }
    }

    // The caller saves what the backups became.
    if lost {
        return Ok(());
    }

    *record = context.store.copy_for_relocation(record, context.wall)?;
    if context.store.relocation_copied(record)? {
        *record = context
            .store
            .hand_over_relocation(record, &candidates, context.wall)?;
    } else if context.store.worker_lost(record.from)? && record.checkpoint.is_some() {
        return Err(Error::conflict(
            "its worker was lost before the sandbox was copied",
        ));
    }
    Ok(())
}

fn landing(context: &mut Context<'_>, record: &mut Relocation, instance: &Instance) -> Result<()> {
    if context.store.stranded(record, instance)? {
        return Err(Error::conflict("its new worker can't be reached"));
    }

    match &instance.observed {
        // It may have finished already.
        ObservedState::Running { .. } | ObservedState::Stopped { outcome: Some(_) } => {}
        ObservedState::Failed { reason, .. } | ObservedState::Unknown { reason } => {
            return Err(Error::conflict(format!(
                "the sandbox failed on its new worker: {reason}"
            )));
        }
        ObservedState::Stopped { outcome: None }
        | ObservedState::Interrupted { .. }
        | ObservedState::Removed => {
            return Err(Error::conflict("the sandbox stopped on its new worker"));
        }
        _ => return Ok(()),
    }

    if let Some(landed) = context.store.land_relocation(record, context.wall)? {
        *record = landed;
    }
    Ok(())
}

// Fills a new volume on the target from the newest backup of a volume that
// was lost with its worker, and prefers one whose files are here.
fn restore_lost(
    root: &StateRoot,
    store: &mut ControllerStore,
    volume: &mut VolumeMove,
    node: NodeId,
    source: &Instance,
    now: UnixMillis,
) -> Result<Volume> {
    let backup = store
        .newest_backup(volume.from, |backup| volume_backup::present(root, backup))?
        .ok_or_else(|| {
            Error::conflict(format!(
                "volume {} was lost with its worker and has no backup",
                volume.from
            ))
        })?;
    volume.restored = Some(Restored {
        backup: backup.id,
        taken_at: backup.taken_at,
    });
    let request = RestoreRequest {
        request_id: volume.request_id,
        backup: backup.id.to_string(),
        node: Some(node),
        size_mib: None,
    };
    Ok(store.restore_volume(volume.from, &request, node, Some(source.id), now)?)
}
