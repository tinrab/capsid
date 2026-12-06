use std::path::Path;

use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::Context;
use capsid_error::Result;
use capsid_model::{
    Category, NodeId, RequestId, cluster::Labels, relocation::MoveRequest, volume::Volume,
};
use capsid_placement::node::Capability;
use capsid_protocol::reason;
use capsid_store::ControllerStore;
use capsid_volume::{backup as volume_backup, transfer as volumes};

use crate::moves::draining;

// Moves the volumes that drains ask for, deletes the old allocation of each
// imported volume, and removes the controller's copy of finished moves.
pub(crate) fn poll(context: &mut Context<'_>) -> Result<()> {
    for volume in context.store.drain_volume_moves()? {
        let Some(target) = volume_target(context.store, context.root, &volume)? else {
            continue;
        };
        let request = MoveRequest {
            request_id: RequestId::new(),
            node: Some(target),
        };
        match context.store.move_volume(volume.id, &request, target, None) {
            Err(error) if matches!(error.category(), Category::Busy | Category::QuotaExceeded) => {}
            result => {
                result?;
            }
        }
    }

    for old in context.store.advance_volume_moves()? {
        volumes::discard(context.root, old.id)?;
    }

    context.store.schedule_backups(context.wall)?;
    volume_backup::sweep(context.root, &context.store.list_backups(None)?)?;
    // The controller backs up the volumes of its own host itself; workers
    // take theirs in their delivery task.
    for backup in context.store.list_local_backups()? {
        let volume = context.store.find_volume(backup.volume)?;
        let captured = volume_backup::capture_blocking(context.root, &volume, backup.id)
            .and_then(|()| volume_backup::publish_capture(context.root, &volume, backup.id));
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
