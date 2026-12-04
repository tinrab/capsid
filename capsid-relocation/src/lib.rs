pub mod checkpoint;
pub mod restart;

pub mod template;

use std::path::Path;

use capsid_model::{
    Category, CheckpointId, DesiredState, Instance, NodeId, ObservedState, OperationKind,
    RequestId,
    checkpoint::{self, Checkpoint},
    cluster::Labels,
    drain::Mode,
    relocation::{MoveRequest, Relocation, Restored, State, VolumeMove},
    volume::{self, Volume, backup::RestoreRequest},
};
use capsid_protocol::{ErrorReport, reason};
use capsid_store::{ControllerStore, NewInstance};
use capsid_placement::node::Capability;

use capsid_cluster_registry::placement::{placement_candidates, restore_candidates};
use capsid_controller::Context;
use capsid_volume::{transfer as volumes, backup as volume_backup};
use capsid_error::{Error, Result};

// Starts the moves that drains ask for and advances every move by a step.
pub fn poll(context: &mut Context<'_>) -> Result<()> {
    context.store.settle_lost_workers()?;
    poll_volumes(context)?;
    for (drain, instance) in context.store.drain_moves()? {
        let request = MoveRequest {
            request_id: RequestId::new(),
            node: None,
        };
        match context
            .store
            .create_relocation(&instance.id.to_string(), &request, Some(drain))
        {
            // Checkpoints run one at a time; the next poll starts the next move.
            Err(error) if error.category() == Category::Busy => break,
            result => {
                result?;
            }
        }
    }

    // A sandbox with volumes and a restart policy on a lost worker comes back
    // through a move that restores its volumes; one try each.
    for instance in context.store.recovery_moves()? {
        let request = MoveRequest {
            request_id: RequestId::new(),
            node: None,
        };
        match context
            .store
            .create_relocation(&instance.id.to_string(), &request, None)
        {
            Err(error) if error.category() == Category::Busy => {}
            result => {
                result?;
            }
        }
    }

    for record in context.store.list_active_relocations()? {
        let mut next = record.clone();
        match step(context, &mut next) {
            Ok(()) => next.blocked = None,
            Err(error) if error.category() == Category::Busy => {
                next.blocked = Some(error.report().to_string());
            }
            Err(error) => {
                next.blocked = None;
                next.state = match next.state {
                    State::Reverting { reason } => State::Failed {
                        reason: format!("{reason}; reverting failed: {}", error.report()),
                    },
                    _ => State::Reverting {
                        reason: error.report().to_string(),
                    },
                };
            }
        }

        if next != record {
            context.store.advance_relocation(&record, &next)?;
        }
    }
    Ok(())
}

fn step(context: &mut Context<'_>, record: &mut Relocation) -> Result<()> {
    let root = context.root;
    let store = &mut *context.store;
    let checkpoint = record
        .checkpoint
        .map(|id| store.find_checkpoint(CheckpointId::from_uuid(id)))
        .transpose()?;
    let source = store.find_instance(record.instance)?;
    match record.state.clone() {
        State::Checkpointing => match &with_checkpoint(checkpoint.as_ref())?.state {
            checkpoint::State::Ready => {
                let checkpoint = with_checkpoint(checkpoint.as_ref())?;
                let replacement = replace(store, root, record, checkpoint, &source)?;
                record.replacement = Some(replacement.id);
                record.state = State::Restoring;
            }
            checkpoint::State::Failed { error, .. } => {
                record.state = State::Failed {
                    reason: format!("the checkpoint failed: {error}"),
                };
            }
            checkpoint::State::Deleting | checkpoint::State::Deleted => {
                record.state = State::Failed {
                    reason: "the checkpoint was removed".into(),
                };
            }
            _ => {}
        },
        State::Stopping => {
            // The target is chosen before the source stops, so a sandbox
            // that has nowhere to go keeps running.
            let node = cold_target(store, root, record, &source)?;
            record.node = Some(node);
            let lost = match source.worker {
                Some(worker) => store.worker_lost(worker)?,
                None => false,
            };
            if lost {
                record.state = State::MovingVolumes;
            } else if source.desired == DesiredState::Running {
                store.request_operation(source.id, RequestId::new(), OperationKind::Stop)?;
            } else if stopped(&source) {
                record.state = State::MovingVolumes;
            }
        }
        State::MovingVolumes => {
            let node = record
                .node
                .ok_or_else(|| Error::internal("a volume move has no target worker"))?;
            let mut ready = true;
            for volume in &mut record.volumes {
                let to = match volume.to {
                    Some(to) => to,
                    None => {
                        let new = if store.find_volume(volume.from)?.state == volume::State::Lost {
                            restore_lost(store, volume, node, &source)?
                        } else {
                            let request = MoveRequest {
                                request_id: volume.request_id,
                                node: Some(node),
                            };
                            store.move_volume(
                                &volume.from.to_string(),
                                &request,
                                node,
                                Some(source.id),
                            )?
                        };
                        volume.to = Some(new.id);
                        new.id
                    }
                };
                match store.find_volume(to)?.state {
                    volume::State::Ready => {}
                    volume::State::Creating => ready = false,
                    volume::State::Failed { reason } => {
                        return Err(Error::conflict(format!("a volume did not move: {reason}")));
                    }
                    _ => return Err(Error::conflict("a moved volume was removed")),
                }
            }

            if ready {
                if record.workload.is_some() {
                    store.remap_service(record)?;
                } else {
                    let replacement = start(store, root, record, &source)?;
                    record.replacement = Some(replacement.id);
                }

                record.state = State::Starting;
            }
        }
        State::Restoring | State::Starting => {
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
            match &replacement.observed {
                ObservedState::Running {
                    application_ready, ..
                } if *application_ready || replacement.spec.process.readiness.is_none() => {
                    record.state = State::Removing;
                }
                ObservedState::Failed { reason, .. } | ObservedState::Unknown { reason } => {
                    return Err(Error::conflict(format!("the replacement failed: {reason}")));
                }
                ObservedState::Stopped { .. } | ObservedState::Removed => {
                    return Err(Error::conflict("the replacement stopped"));
                }
                _ => {}
            }
        }
        // The service retires its old replica itself.
        State::Removing if record.workload.is_some() => {
            if source.observed == ObservedState::Removed {
                record.state = State::Moved;
            }
        }
        State::Removing => {
            let removed = match &checkpoint {
                Some(checkpoint) => remove_checkpoint(store, checkpoint)?,
                None => true,
            };
            if removed {
                if source.desired != DesiredState::Absent {
                    store.request_operation(source.id, RequestId::new(), OperationKind::Remove)?;
                } else if source.observed == ObservedState::Removed {
                    record.state = State::Moved;
                }
            }
        }
        State::Reverting { reason } => {
            let reverted = match &checkpoint {
                Some(checkpoint) => revert(store, record, checkpoint, &source)?,
                // Once the service points at the moved volumes, it owns the
                // replacement replica; the move only reports the failure.
                None if record.workload.is_some()
                    && store.workload_launch(record.replacement_request)? =>
                {
                    true
                }
                None => revert_cold(store, record, &source)?,
            };
            if reverted {
                record.state = State::Failed { reason };
            }
        }
        State::Moved | State::Failed { .. } => {}
    }
    Ok(())
}

// Creates the instance that restores the checkpoint on another worker under
// the source's name; a retried step finds it by its creation request.
fn replace(
    store: &mut ControllerStore,
    root: &Path,
    record: &Relocation,
    checkpoint: &Checkpoint,
    source: &Instance,
) -> Result<Instance> {
    let manifest = checkpoint
        .manifest
        .as_ref()
        .ok_or_else(|| Error::conflict("the checkpoint has no complete manifest"))?;
    let draining = draining(store)?;
    let candidates: Vec<_> = restore_candidates(store, root, &Labels::default(), manifest)?
        .into_iter()
        .filter(|candidate| {
            Some(candidate.node) != source.worker && !draining.contains(&candidate.node)
        })
        .collect();
    let mut spec = manifest.spec.clone();
    spec.name = source.spec.name.clone();
    let new = NewInstance::new(record.replacement_request, spec)
        .fork(checkpoint.id)
        .replaces(source.id);
    let creation = match record.node {
        Some(node) => {
            if !candidates.iter().any(|candidate| candidate.node == node) {
                return Err(Error::conflict(format!(
                    "worker {node} is not an online worker that can restore this sandbox"
                )));
            }
            store.create_instance(new.targeted(node, &candidates))?
        }
        None => {
            if candidates.is_empty() {
                return Err(Error::conflict(
                    "no other online worker can restore this sandbox",
                ));
            }
            store.create_instance(new.scheduled(&candidates))?
        }
    };
    Ok(creation.instance)
}

// Removes the move's checkpoint and answers whether it is gone.
fn remove_checkpoint(store: &mut ControllerStore, checkpoint: &Checkpoint) -> Result<bool> {
    match checkpoint.state {
        checkpoint::State::Deleted => Ok(true),
        checkpoint::State::Ready | checkpoint::State::Failed { .. } => {
            store.remove_checkpoint(&checkpoint.id.to_string(), RequestId::new())?;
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
            if !store.remote_restart_ready(&source)? {
                return Ok(false);
            }

            store.restore_checkpoint(&checkpoint.id.to_string(), RequestId::new())?;
            Ok(false)
        }
        checkpoint::State::Restoring { .. } => Ok(false),
        _ => remove_checkpoint(store, checkpoint),
    }
}

fn with_checkpoint(checkpoint: Option<&Checkpoint>) -> Result<&Checkpoint> {
    checkpoint.ok_or_else(|| Error::internal("a checkpoint move has no checkpoint"))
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
    store: &ControllerStore,
    root: &Path,
    record: &Relocation,
    source: &Instance,
) -> Result<NodeId> {
    let mut size_mib = 0;
    for volume in &record.volumes {
        size_mib += store.find_volume(volume.from)?.spec.size_mib;
    }

    let draining = draining(store)?;
    for candidate in placement_candidates(store, root, &Labels::default())? {
        if Some(candidate.node) == source.worker
            || record.node.is_some_and(|node| node != candidate.node)
            || draining.contains(&candidate.node)
            || !candidate.report.has(Capability::RemoteVolumes)
            || !candidate.report.has(Capability::Execution)
        {
            continue;
        }

        if store
            .admit_remote_volume(candidate.node, &candidate.report, size_mib)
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
    Ok(store.restore_volume(
        &volume.from.to_string(),
        &request,
        Some(node),
        Some(source.id),
    )?)
}

// Creates the replacement that starts cold on the target with the moved
// volumes under the source's name; a retried step finds it by its creation
// request.
fn start(
    store: &mut ControllerStore,
    root: &Path,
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

    let candidates = placement_candidates(store, root, &Labels::default())?;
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

fn draining(store: &ControllerStore) -> Result<Vec<NodeId>> {
    Ok(store
        .list_node_policies()?
        .into_iter()
        .filter(|policy| matches!(policy.mode, Mode::Draining { .. }))
        .map(|policy| policy.node)
        .collect())
}

// Moves the volumes that drains ask for, deletes the old allocation of each
// imported volume, and removes the controller's copy of finished moves.
fn poll_volumes(context: &mut Context<'_>) -> Result<()> {
    let root = context.root;
    for volume in context.store.drain_volume_moves()? {
        let Some(target) = volume_target(context.store, root, &volume)? else {
            continue;
        };
        let request = MoveRequest {
            request_id: RequestId::new(),
            node: Some(target),
        };
        match context
            .store
            .move_volume(&volume.id.to_string(), &request, target, None)
        {
            Err(error) if error.category() == Category::Busy => {}
            result => {
                result?;
            }
        }
    }

    for old in context.store.advance_volume_moves()? {
        volumes::discard(root, old.id)?;
    }

    context.store.schedule_backups(context.wall)?;
    volumes::sweep_backups(root, &context.store.list_backups(None)?)?;
    // The controller backs up the volumes of its own host itself; workers
    // take theirs in their delivery task.
    for backup in context.store.list_local_backups()? {
        let volume = context.store.find_volume(backup.volume)?;
        let captured = volume_backup::capture_blocking(root, &volume, backup.id)
            .and_then(|()| volumes::publish_capture(root, &volume, backup.id));
        match captured {
            Ok(()) => context.store.finish_backup(backup.id, context.wall)?,
            Err(error) if error.category() == Category::Busy => {}
            Err(error) => context.store.fail_backup(backup.id, &reason::of(&error))?,
        }
    }
    Ok(())
}

// An online worker other than the volume's, not draining, that stores
// volumes and has room for this one.
pub fn volume_target(
    store: &ControllerStore,
    root: &Path,
    volume: &Volume,
) -> Result<Option<NodeId>> {
    let draining = draining(store)?;
    for candidate in placement_candidates(store, root, &Labels::default())? {
        if Some(candidate.node) == volume.worker
            || draining.contains(&candidate.node)
            || !candidate.report.has(Capability::RemoteVolumes)
        {
            continue;
        }

        if store
            .admit_remote_volume(candidate.node, &candidate.report, volume.spec.size_mib)
            .is_ok()
        {
            return Ok(Some(candidate.node));
        }
    }
    Ok(None)
}
