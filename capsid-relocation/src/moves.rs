use capsid_cluster_registry::placement::{placement_candidates, restore_candidates};
use capsid_controller::Context;
use capsid_core::ErrorReport;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, Instance, InstanceSpec, NodeId, ObservedState, OperationKind, RequestId,
    checkpoint::{self, Checkpoint},
    drain::Mode,
    relocation::{MoveRequest, Relocation, Restored, State, VolumeMove},
    volume::{self, Volume, backup::RestoreRequest},
};
use capsid_placement::node::Capability;
use capsid_protocol::reason;
use capsid_store::{ControllerStore, NewInstance};

// The state a move takes after a step fails: it reverts, and a failed revert
// ends the move.
pub(crate) fn fail(state: State, error: &Error) -> State {
    match state {
        State::Reverting { reason } => State::Failed {
            reason: reason::truncate(&format!("{reason}; reverting failed: {}", error.report())),
        },
        _ => State::Reverting {
            reason: reason::of(error),
        },
    }
}

pub(crate) fn step(context: &mut Context<'_>, record: &mut Relocation) -> Result<()> {
    let checkpoint = record
        .checkpoint
        .map(|id| context.store.find_checkpoint(id))
        .transpose()?;
    let source = context.store.find_instance(record.instance)?;
    match record.state.clone() {
        State::Checkpointing => checkpointing(context, record, checkpoint.as_ref(), &source),
        State::Stopping => stopping(context, record, &source),
        State::MovingVolumes => moving_volumes(context, record, &source),
        State::Restoring | State::Starting => starting(context.store, record),
        // The service retires its old replica itself.
        State::Removing if record.workload.is_some() => {
            if source.observed == ObservedState::Removed {
                record.state = State::Moved;
            }
            Ok(())
        }
        State::Removing => removing(context.store, record, checkpoint.as_ref(), &source),
        State::Reverting { reason } => {
            reverting(context.store, record, checkpoint.as_ref(), &source, reason)
        }
        State::Moved | State::Failed { .. } => Ok(()),
    }
}

fn checkpointing(
    context: &mut Context<'_>,
    record: &mut Relocation,
    checkpoint: Option<&Checkpoint>,
    source: &Instance,
) -> Result<()> {
    let checkpoint =
        checkpoint.ok_or_else(|| Error::internal("a checkpoint move has no checkpoint"))?;
    match &checkpoint.state {
        checkpoint::State::Ready => {
            let replacement = replace(context.root, context.store, record, checkpoint, source)?;
            record.replacement = Some(replacement.id);
            record.state = State::Restoring;
        }
        checkpoint::State::Failed { error, .. } => {
            record.state = State::Failed {
                reason: reason::truncate(&format!("the checkpoint failed: {error}")),
            };
        }
        checkpoint::State::Deleting | checkpoint::State::Deleted => {
            record.state = State::Failed {
                reason: "the checkpoint was removed".into(),
            };
        }
        _ => {}
    }
    Ok(())
}

fn stopping(context: &mut Context<'_>, record: &mut Relocation, source: &Instance) -> Result<()> {
    // The target is chosen before the source stops, so a sandbox that has
    // nowhere to go keeps running.
    record.node = Some(cold_target(context.root, context.store, record, source)?);
    if context.store.worker_lost(source.worker)? {
        record.state = State::MovingVolumes;
    } else if source.desired == DesiredState::Running {
        context
            .store
            .request_operation(source.id, RequestId::new(), OperationKind::Stop)?;
    } else if stopped(source) {
        record.state = State::MovingVolumes;
    }
    Ok(())
}

fn moving_volumes(
    context: &mut Context<'_>,
    record: &mut Relocation,
    source: &Instance,
) -> Result<()> {
    let node = record
        .node
        .ok_or_else(|| Error::internal("a volume move has no target worker"))?;
    let mut ready = true;
    for volume in &mut record.volumes {
        let to = if let Some(to) = volume.to {
            to
        } else {
            let new = if context.store.find_volume(volume.from)?.state == volume::State::Lost {
                restore_lost(context.store, volume, node, source)?
            } else {
                let request = MoveRequest {
                    request_id: volume.request_id,
                    node: Some(node),
                    force: false,
                };
                context
                    .store
                    .move_volume(volume.from, &request, node, Some(source.id))?
            };
            volume.to = Some(new.id);
            new.id
        };
        match context.store.find_volume(to)?.state {
            volume::State::Ready => {}
            volume::State::Creating => ready = false,
            volume::State::Failed { reason } => {
                return Err(Error::conflict(format!("a volume did not move: {reason}")));
            }
            _ => return Err(Error::conflict("a moved volume was removed")),
        }
    }

    if !ready {
        return Ok(());
    }

    if record.workload.is_some() {
        context.store.remap_service(record, context.wall)?;
    } else {
        let replacement = start(context.root, context.store, record, source)?;
        record.replacement = Some(replacement.id);
    }

    record.state = State::Starting;
    Ok(())
}

fn starting(store: &ControllerStore, record: &mut Relocation) -> Result<()> {
    // The service launches its replacement replica in its own time.
    if record.replacement.is_none() && record.workload.is_some() {
        match store.find_created_instance(record.replacement_request)? {
            Some(replacement) => record.replacement = Some(replacement.id),
            None => return Ok(()),
        }
    }

    let id = record
        .replacement
        .ok_or_else(|| Error::internal("a restoring move has no replacement"))?;
    let replacement = store.find_instance(id)?;
    if replacement.observed_ready() {
        record.state = State::Removing;
        return Ok(());
    }

    match &replacement.observed {
        ObservedState::Failed { reason, .. } | ObservedState::Unknown { reason } => {
            Err(Error::conflict(format!("the replacement failed: {reason}")))
        }
        ObservedState::Stopped { .. } | ObservedState::Removed => {
            Err(Error::conflict("the replacement stopped"))
        }
        _ => Ok(()),
    }
}

fn removing(
    store: &mut ControllerStore,
    record: &mut Relocation,
    checkpoint: Option<&Checkpoint>,
    source: &Instance,
) -> Result<()> {
    let removed = match checkpoint {
        Some(checkpoint) => remove_checkpoint(store, checkpoint)?,
        None => true,
    };
    if !removed {
        return Ok(());
    }

    if source.desired != DesiredState::Absent {
        store.request_operation(source.id, RequestId::new(), OperationKind::Remove)?;
    } else if source.observed == ObservedState::Removed {
        record.state = State::Moved;
    }
    Ok(())
}

fn reverting(
    store: &mut ControllerStore,
    record: &mut Relocation,
    checkpoint: Option<&Checkpoint>,
    source: &Instance,
    reason: String,
) -> Result<()> {
    let reverted = match checkpoint {
        Some(checkpoint) => revert(store, record, checkpoint, source)?,
        // Once the service points at the moved volumes, it owns the
        // replacement replica; the move only reports the failure.
        None if record.workload.is_some()
            && store.workload_launch(record.replacement_request)? =>
        {
            true
        }
        None => revert_cold(store, record, source)?,
    };
    if reverted {
        record.state = State::Failed { reason };
    }
    Ok(())
}

// Creates the instance that restores the checkpoint on another worker under
// the source's name; a retried step finds it by its creation request.
fn replace(
    root: &StateRoot,
    store: &mut ControllerStore,
    record: &Relocation,
    checkpoint: &Checkpoint,
    source: &Instance,
) -> Result<Instance> {
    let manifest = checkpoint
        .manifest
        .as_ref()
        .ok_or_else(|| Error::conflict("the checkpoint has no complete manifest"))?;
    let draining = draining(store)?;
    let candidates: Vec<_> = restore_candidates(root, store, manifest, checkpoint.holder)?
        .into_iter()
        .filter(|candidate| candidate.node != source.worker && !draining.contains(&candidate.node))
        .collect();
    let mut spec = manifest.spec.clone();
    spec.name = source.spec.name.clone();
    repin(&mut spec, record);
    let new = NewInstance::new(record.replacement_request, spec)
        .fork(checkpoint.id)
        .replaces(source.id);
    let creation = if let Some(node) = record.node {
        if !candidates.iter().any(|candidate| candidate.node == node) {
            return Err(Error::conflict(format!(
                "worker {node} is not an online worker that can restore this sandbox"
            )));
        }
        store.create_instance(new.targeted(node, &candidates))?
    } else {
        if candidates.is_empty() {
            return Err(Error::conflict(
                "no other online worker can restore this sandbox",
            ));
        }
        store.create_instance(new.scheduled(&candidates))?
    };
    Ok(creation.instance)
}

// A sandbox pinned to its old worker is pinned to the one it moves to.
fn repin(spec: &mut InstanceSpec, record: &Relocation) {
    if spec.placement.node.is_some() {
        spec.placement.node = record.node;
    }
}

// Removes the move's checkpoint and answers whether it is gone.
fn remove_checkpoint(store: &mut ControllerStore, checkpoint: &Checkpoint) -> Result<bool> {
    match checkpoint.state {
        checkpoint::State::Deleted => Ok(true),
        checkpoint::State::Ready | checkpoint::State::Failed { .. } => {
            store.remove_checkpoint(checkpoint.id, RequestId::new())?;
            Ok(false)
        }
        _ => Ok(false),
    }
}

// Removes a replacement, gives the source its name back, restores the source
// from the checkpoint where it ran, and removes the checkpoint. Answers
// whether every step is done.
fn revert(
    store: &mut ControllerStore,
    record: &Relocation,
    checkpoint: &Checkpoint,
    source: &Instance,
) -> Result<bool> {
    if !remove_replacement(store, record)? {
        return Ok(false);
    }

    let source = if source.replaced_by.is_some() {
        store.reclaim_relocated_name(record)?
    } else {
        source.clone()
    };
    match checkpoint.state {
        checkpoint::State::Ready
            if source.attempt == checkpoint.source_attempt
                && source.desired == DesiredState::Stopped =>
        {
            if !store.restart_ready(&source)? {
                return Ok(false);
            }

            store.restore_checkpoint(checkpoint.id, RequestId::new())?;
            Ok(false)
        }
        checkpoint::State::Restoring { .. } => Ok(false),
        _ => remove_checkpoint(store, checkpoint),
    }
}

fn stopped(instance: &Instance) -> bool {
    instance.desired != DesiredState::Running
        && matches!(
            instance.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        )
}

// Stops and removes a move's replacement, and answers whether it is gone.
fn remove_replacement(store: &mut ControllerStore, record: &Relocation) -> Result<bool> {
    let Some(id) = record.replacement else {
        return Ok(true);
    };
    let replacement = store.find_instance(id)?;
    let stopped = matches!(
        replacement.observed,
        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
    );
    match replacement.desired {
        DesiredState::Absent => Ok(replacement.observed == ObservedState::Removed),
        _ if stopped => {
            store.request_operation(id, RequestId::new(), OperationKind::Remove)?;
            Ok(false)
        }
        DesiredState::Running => {
            store.request_operation(id, RequestId::new(), OperationKind::Stop)?;
            Ok(false)
        }
        DesiredState::Stopped => Ok(false),
    }
}

// An online worker other than the source's, not draining, that runs
// instances and has room for every volume the sandbox mounts; the
// requested worker if the move names one.
fn cold_target(
    root: &StateRoot,
    store: &ControllerStore,
    record: &Relocation,
    source: &Instance,
) -> Result<NodeId> {
    let mut size_mib = 0;
    for volume in &record.volumes {
        size_mib += store.find_volume(volume.from)?.spec.size_mib;
    }

    let draining = draining(store)?;
    for candidate in placement_candidates(root, store)? {
        if candidate.node == source.worker
            || record.node.is_some_and(|node| node != candidate.node)
            || draining.contains(&candidate.node)
            || !candidate.report.has(Capability::Volumes)
            || !candidate.report.has(Capability::Execution)
            || !store.admits_rules(source, &candidate.report)?
        {
            continue;
        }

        if store
            .admit_volume(candidate.node, &candidate.report, size_mib)
            .is_ok()
        {
            return Ok(candidate.node);
        }
    }
    Err(Error::busy(
        "no other online worker has room for the sandbox and its volumes",
    ))
}

// Fills a new volume on the target from the newest backup of a volume that
// was lost with its worker.
fn restore_lost(
    store: &mut ControllerStore,
    volume: &mut VolumeMove,
    node: NodeId,
    source: &Instance,
) -> Result<Volume> {
    let backup = store.newest_backup(volume.from)?.ok_or_else(|| {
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
    };
    Ok(store.restore_volume(volume.from, &request, node, Some(source.id))?)
}

// Creates the replacement that starts cold on the target with the moved
// volumes under the source's name; a retried step finds it by its creation
// request.
fn start(
    root: &StateRoot,
    store: &mut ControllerStore,
    record: &Relocation,
    source: &Instance,
) -> Result<Instance> {
    let node = record
        .node
        .ok_or_else(|| Error::internal("a volume move has no target worker"))?;
    let mut spec = source.spec.clone();
    // A restore already remapped the source's mounts to the new volumes.
    for mount in &mut spec.mounts {
        mount.volume = record
            .volumes
            .iter()
            .find(|volume| volume.from == mount.volume || volume.to == Some(mount.volume))
            .and_then(|volume| volume.to)
            .ok_or_else(|| Error::internal("a mounted volume did not move"))?;
    }

    repin(&mut spec, record);
    let candidates = placement_candidates(root, store)?;
    let new = NewInstance::new(record.replacement_request, spec)
        .replaces(source.id)
        .targeted(node, &candidates);
    Ok(store.create_instance(new)?.instance)
}

// Removes a replacement, gives the source its name back, and starts the
// source again where its volumes still are. A volume that already moved
// stays moved, and the source stays stopped. Answers whether every step is
// done.
fn revert_cold(
    store: &mut ControllerStore,
    record: &Relocation,
    source: &Instance,
) -> Result<bool> {
    if !remove_replacement(store, record)? {
        return Ok(false);
    }

    let source = if source.replaced_by.is_some() {
        store.reclaim_relocated_name(record)?
    } else {
        source.clone()
    };
    for volume in &record.volumes {
        let old = store.find_volume(volume.from)?;
        if old.moving.is_some() {
            return Ok(false);
        }

        if old.state != volume::State::Ready {
            return Ok(true);
        }
    }

    if stopped(&source) {
        store.request_operation(source.id, RequestId::new(), OperationKind::Start)?;
    }
    Ok(true)
}

pub(crate) fn draining(store: &ControllerStore) -> Result<Vec<NodeId>> {
    Ok(store
        .list_node_policies()?
        .into_iter()
        .filter(|policy| matches!(policy.mode, Mode::Draining { .. }))
        .map(|policy| policy.node)
        .collect())
}
