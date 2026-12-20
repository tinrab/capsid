use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::Context;
use capsid_core::Category;
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_model::{NodeId, RequestId, relocation::MoveRequest, volume::Volume};
use capsid_store::ControllerStore;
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
        match context.store.move_volume(volume.id, &request, target, None) {
            Err(error) if matches!(error.category(), Category::Busy | Category::QuotaExceeded) => {}
            result => {
                result?;
            }
        }
    }

    for volume in context.store.advance_volume_moves()? {
        volumes::discard(context.root, volume.id)?;
    }

    context.store.schedule_backups(context.wall)?;
    volume_backup::sweep(context.root, &context.store.list_backups(None)?)?;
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
