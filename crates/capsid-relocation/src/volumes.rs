use std::collections::BTreeSet;

use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    NodeId, RequestId,
    relocation::MoveRequest,
    snapshot::Refill,
    time::UnixMillis,
    volume::{State, Volume, backup::RestoreRequest},
};
use capsid_protocol::reason;
use capsid_store::{ControllerStore, Scope};
use capsid_volume::{backup as volume_backup, transfer as volumes};

// Moves the volumes that drains ask for, deletes the old allocation of each
// imported volume, and removes the controller's copy of finished moves.
pub(crate) fn poll(context: &mut Context<'_>) -> Result<()> {
    for volume in context.store.drain_volume_moves()? {
        let Some(target) = volume_target(context.root, context.store, &volume)? else {
            continue;
        };
        let request = MoveRequest {
            request_id: RequestId::new(),
            node: Some(target),
            force: false,
        };
        match context
            .store
            .move_volume(volume.id, &request, target, context.wall)
        {
            Err(error) if error.is_temporary_refusal() => {}
            result => {
                result?;
            }
        }
    }

    for volume in context.store.advance_volume_moves(context.wall)? {
        volumes::discard(context.root, volume.id)?;
    }

    context.store.schedule_backups(context.wall)?;
    Ok(())
}

// Another worker with room for the volume, or none yet.
pub fn volume_target(
    root: &StateRoot,
    store: &ControllerStore,
    volume: &Volume,
) -> Result<Option<NodeId>> {
    let candidates = placement_candidates(root, store)?;
    match store.place_volume(
        volume.project,
        &volume.spec,
        &candidates,
        Some(volume.worker),
    ) {
        Ok(node) => Ok(Some(node)),
        Err(error) if error.is_temporary_refusal() => Ok(None),
        Err(error) => Err(error.into()),
    }
}

// Fills the lost volumes from their newest backups, but for those of sandboxes
// that start elsewhere, which bring theirs.
pub fn refill(context: &mut Context<'_>) -> Result<Vec<Refill>> {
    let store = &mut *context.store;
    store.set_scope(Scope::All);
    let returning = store
        .recovery_moves()?
        .into_iter()
        .map(|wanted| wanted.instance.id)
        .chain(
            store
                .list_active_relocations()?
                .into_iter()
                .map(|relocation| relocation.instance),
        );
    let mut brought = BTreeSet::new();
    for instance in returning {
        let mounts = store.find_instance(instance)?.spec.mounts;
        brought.extend(mounts.iter().map(|mount| mount.volume));
    }

    let mut refills = Vec::new();
    for volume in store.list_volumes()? {
        if volume.state != State::Lost || brought.contains(&volume.id) {
            continue;
        }

        let filled = fill(context, &volume);
        let (backed_up_at, failure) = match filled {
            Ok(taken_at) => (taken_at, None),
            Err(error) => (None, Some(reason::of(&error))),
        };
        refills.push(Refill {
            project: volume.project,
            volume: volume.spec.name,
            backed_up_at,
            failure,
        });
    }
    Ok(refills)
}

fn fill(context: &mut Context<'_>, volume: &Volume) -> Result<Option<UnixMillis>> {
    let backup = context
        .store
        .newest_backup(volume.id, |backup| {
            volume_backup::present(context.root, backup)
        })?
        .ok_or_else(|| Error::not_found("it has no backup"))?;
    let node = volume_target(context.root, context.store, volume)?
        .ok_or_else(|| Error::busy("no online worker has room for it"))?;
    let request = RestoreRequest {
        request_id: RequestId::new(),
        backup: backup.id.to_string(),
        node: Some(node),
        size_mib: None,
    };
    context
        .store
        .restore_volume(volume.id, &request, node, None, context.wall)?;
    Ok(backup.taken_at)
}
