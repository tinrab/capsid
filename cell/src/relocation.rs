use cell_model::{
    Category, CheckpointId, DesiredState, Instance, NodeId, ObservedState, OperationKind,
    RequestId,
    checkpoint::{self, Checkpoint},
    cluster::Labels,
    drain::Mode,
    relocation::{MoveRequest, Relocation, State},
    volume::Volume,
};
use cell_protocol::ErrorReport;
use cell_store::{ControllerStore, NewInstance, node::Capability};

use crate::{
    cluster::{placement_candidates, restore_candidates},
    controller::Context,
    error::{Error, Result},
    transfer::volume as volumes,
};

// Starts the moves that drains ask for and advances every move by a step.
pub(crate) fn poll(context: &mut Context<'_>) -> Result<()> {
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
    let store = &mut *context.store;
    let checkpoint = store.find_checkpoint(CheckpointId::from_uuid(record.checkpoint))?;
    let source = store.find_instance(record.instance)?;
    match record.state.clone() {
        State::Checkpointing => match &checkpoint.state {
            checkpoint::State::Ready => {
                let replacement = replace(store, context.root, record, &checkpoint, &source)?;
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
        State::Restoring => {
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
        State::Removing => {
            if remove_checkpoint(store, &checkpoint)? {
                if source.desired != DesiredState::Absent {
                    store.request_operation(source.id, RequestId::new(), OperationKind::Remove)?;
                } else if source.observed == ObservedState::Removed {
                    record.state = State::Moved;
                }
            }
        }
        State::Reverting { reason } => {
            if revert(store, record, &checkpoint, &source)? {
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
    root: &std::path::Path,
    record: &Relocation,
    checkpoint: &Checkpoint,
    source: &Instance,
) -> Result<Instance> {
    let manifest = checkpoint
        .manifest
        .as_ref()
        .ok_or_else(|| Error::conflict("the checkpoint has no complete manifest"))?;
    let draining: Vec<_> = store
        .list_node_policies()?
        .into_iter()
        .filter(|policy| matches!(policy.mode, Mode::Draining { .. }))
        .map(|policy| policy.node)
        .collect();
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
    if let Some(id) = record.replacement {
        let replacement = store.find_instance(id)?;
        let stopped = matches!(
            replacement.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        );
        match replacement.desired {
            DesiredState::Absent if replacement.observed == ObservedState::Removed => {}
            DesiredState::Absent => return Ok(false),
            _ if stopped => {
                store.request_operation(id, RequestId::new(), OperationKind::Remove)?;
                return Ok(false);
            }
            DesiredState::Running => {
                store.request_operation(id, RequestId::new(), OperationKind::Stop)?;
                return Ok(false);
            }
            DesiredState::Stopped => return Ok(false),
        }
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
            .move_volume(&volume.id.to_string(), &request, target)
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
    Ok(())
}

// An online worker other than the volume's, not draining, that stores
// volumes and has room for this one.
pub(crate) fn volume_target(
    store: &ControllerStore,
    root: &std::path::Path,
    volume: &Volume,
) -> Result<Option<NodeId>> {
    let draining: Vec<_> = store
        .list_node_policies()?
        .into_iter()
        .filter(|policy| matches!(policy.mode, Mode::Draining { .. }))
        .map(|policy| policy.node)
        .collect();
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
