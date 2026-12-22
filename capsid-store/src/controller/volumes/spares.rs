use capsid_database::{Result, StoreError, records};
use capsid_model::{
    CheckpointId, Instance, NodeId, RequestId, VolumeId,
    time::UnixMillis,
    volume::{Export, Moving, Purpose, Source, State, Volume},
};
use rusqlite::Connection;

use crate::controller::{
    failure,
    volumes::{
        self,
        backups::reassign_backups,
        catalog::{NewVolume, insert_new},
        update_volume,
    },
};

const GET_REQUESTED_VOLUME: &str =
    "SELECT record FROM volumes WHERE json_extract(record, '$.request_id') = ?1";

// Fills a spare of a volume on `node` from its data. Nothing but the sandbox
// that travels with it may use the volume meanwhile.
pub(crate) fn prepare(
    tx: &Connection,
    old: Volume,
    request: RequestId,
    node: NodeId,
    now: UnixMillis,
) -> Result<Volume> {
    if let Some(spare) = records::get(tx, GET_REQUESTED_VOLUME, [request])? {
        return Ok(spare);
    }

    if old.worker == node {
        return Err(StoreError::conflict("the volume is already on that worker"));
    }

    let spare = insert(tx, &old, request, node, Source::Volume { id: old.id }, now)?;
    update_volume(
        tx,
        &Volume {
            moving: Some(Moving {
                to: spare.id,
                export: Export::Requested,
                purpose: Purpose::Spare,
            }),
            move_error: None,
            ..old
        },
        now,
    )?;
    Ok(spare)
}

// A spare of a volume on `node` that a restore fills from mount `mount` of a
// checkpoint.
pub(crate) fn from_checkpoint(
    tx: &Connection,
    old: &Volume,
    request: RequestId,
    node: NodeId,
    checkpoint: CheckpointId,
    mount: u16,
    now: UnixMillis,
) -> Result<Volume> {
    let source = Source::Checkpoint {
        id: checkpoint,
        mount,
    };
    insert(tx, old, request, node, source, now)
}

fn insert(
    tx: &Connection,
    old: &Volume,
    request: RequestId,
    node: NodeId,
    source: Source,
    now: UnixMillis,
) -> Result<Volume> {
    insert_new(
        tx,
        NewVolume {
            spare: true,
            owner: None,
            backups: None,
            ..NewVolume::replacing(old, request, node, source)
        },
        now,
    )
}

// Puts the spares in the place of the volumes that `instance` mounts: they
// take the names, the owners, and the backups, and the old ones become the
// spares.
pub(crate) fn swap(
    tx: &Connection,
    instance: &mut Instance,
    pairs: &[(VolumeId, VolumeId)],
    now: UnixMillis,
) -> Result<()> {
    for &(from, to) in pairs {
        let mut old = volumes::find(tx, from)?;
        let mut new = volumes::find(tx, to)?;
        // The restore that starts in this transaction fills one that comes from
        // a checkpoint.
        let filled = new.state == State::Ready
            || new.state == State::Creating
                && matches!(new.source, Some(Source::Checkpoint { .. }));
        if !new.spare || old.spare || !filled {
            return Err(StoreError::conflict(format!(
                "volume {} has no ready copy to change over to",
                old.spec.name
            )));
        }

        new.owner = old.owner.take();
        new.backups = old.backups.take();
        new.spare = false;
        new.moving = None;
        old.spare = true;
        old.moving = None;
        // The old one gives up the name before the new one takes it.
        update_volume(tx, &old, now)?;
        update_volume(tx, &new, now)?;
        reassign_backups(tx, from, to, now)?;
        for mount in &mut instance.spec.mounts {
            if mount.volume == from {
                mount.volume = to;
            }
        }
    }
    Ok(())
}

// Deletes a spare, if it is one.
pub(crate) fn discard(tx: &Connection, id: VolumeId, now: UnixMillis) -> Result<()> {
    let mut spare = volumes::find(tx, id)?;
    if spare.spare && !matches!(spare.state, State::Deleting | State::Removed) {
        spare.state = if failure::lost(tx, spare.worker)? {
            State::Removed
        } else {
            State::Deleting
        };
        update_volume(tx, &spare, now)?;
    }
    Ok(())
}
