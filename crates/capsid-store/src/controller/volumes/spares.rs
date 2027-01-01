use capsid_database::{Result, StoreError, records};
use capsid_model::{
    CheckpointId, Instance, NodeId, RequestId, VolumeId,
    time::UnixMillis,
    volume::{Export, Moving, Owner, Purpose, Source, State, Volume},
};
use rusqlite::Connection;

use crate::controller::{
    failure,
    volumes::{
        self,
        backups::{self, reassign_backups},
        catalog::{NewVolume, insert_new},
        update_volume,
    },
};

const VOLUME_BY_REQUEST: &str =
    "SELECT record FROM volumes WHERE json_extract(record, '$.request_id') = ?1";

// Fills a spare of a volume on `node` from its data. Nothing but the sandbox
// that travels with it may use the volume meanwhile.
pub(crate) fn prepare(
    connection: &Connection,
    old: Volume,
    request: RequestId,
    node: NodeId,
    now: UnixMillis,
) -> Result<Volume> {
    if let Some(spare) = records::get(connection, VOLUME_BY_REQUEST, [request])? {
        return Ok(spare);
    }

    if old.worker == node {
        return Err(StoreError::conflict("the volume is already on that worker"));
    }

    let spare = insert(
        connection,
        &old,
        request,
        node,
        Source::Volume { id: old.id },
        now,
    )?;
    update_volume(
        connection,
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
    connection: &Connection,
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
    insert(connection, old, request, node, source, now)
}

fn insert(
    connection: &Connection,
    old: &Volume,
    request: RequestId,
    node: NodeId,
    source: Source,
    now: UnixMillis,
) -> Result<Volume> {
    insert_new(
        connection,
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
    connection: &Connection,
    instance: &mut Instance,
    pairs: &[(VolumeId, VolumeId)],
    now: UnixMillis,
) -> Result<()> {
    for &(from, to) in pairs {
        let mut old = volumes::find(connection, from)?;
        let mut new = volumes::find(connection, to)?;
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

        // The old one may have grown since its copy was made.
        new.grow(old.spec.size_mib);
        new.owner = old.owner.take();
        new.backups = old.backups.take();
        new.spare = false;
        new.moving = None;
        backups::abandon(connection, &mut old, backups::VOLUME_GONE, now)?;
        old.spare = true;
        old.moving = None;
        // The old one gives up the name before the new one takes it.
        update_volume(connection, &old, now)?;
        update_volume(connection, &new, now)?;
        reassign_backups(connection, from, to, now)?;
        for mount in &mut instance.spec.mounts {
            if mount.volume == from {
                mount.volume = to;
            }
        }
    }
    Ok(())
}

// Has the volumes of a replica that another takes the place of, with empty ones,
// go once its worker has stopped it.
pub(crate) fn abandon(
    connection: &Connection,
    instance: &Instance,
    now: UnixMillis,
) -> Result<Vec<Owner>> {
    let mut owners = Vec::new();
    for mount in &instance.spec.mounts {
        let mut old = volumes::find(connection, mount.volume)?;
        owners.extend(old.owner.take());
        backups::abandon(connection, &mut old, backups::VOLUME_GONE, now)?;
        old.spare = true;
        update_volume(connection, &old, now)?;
        discard(connection, old.id, now)?;
    }
    Ok(owners)
}

// Deletes a spare, if it is one.
pub(crate) fn discard(connection: &Connection, id: VolumeId, now: UnixMillis) -> Result<()> {
    let mut spare = volumes::find(connection, id)?;
    if spare.spare && !matches!(spare.state, State::Deleting | State::Removed) {
        spare.state = if failure::lost(connection, spare.worker)? {
            State::Removed
        } else {
            State::Deleting
        };
        update_volume(connection, &spare, now)?;
    }
    Ok(())
}
