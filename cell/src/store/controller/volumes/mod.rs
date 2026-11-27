mod catalog;
mod sync;

use cell_model::NodeId;
use rusqlite::{Connection, params};
use cell_model::volume::{Volume, VolumeState};

use super::{
    ControllerStore, Selector, StoreError, drain, failure, find_volume, management_reservations,
    receipts, records, resolve_mounts,
};
use crate::{worker::admission::Reservations};

const PENDING_RECORDS_ON_WORKER: &str =
    "SELECT record FROM volumes WHERE worker = ?1 AND state IN ('creating', 'deleting')";

const INSERT_VOLUME: &str =
    "INSERT INTO volumes (id, name, worker, state, record) VALUES (?1, ?2, ?3, ?4, ?5)";

const UPDATE_VOLUME: &str = "UPDATE volumes SET name = ?2, state = ?3, record = ?4 WHERE id = ?1";

fn state_kind(volume: &Volume) -> &'static str {
    match volume.state {
        VolumeState::Creating => "creating",
        VolumeState::Ready => "ready",
        VolumeState::Failed { .. } => "failed",
        VolumeState::Deleting => "deleting",
        VolumeState::Removed => "removed",
    }
}

fn insert_volume(connection: &Connection, volume: &Volume) -> Result<(), StoreError> {
    connection.execute(
        INSERT_VOLUME,
        params![
            volume.id,
            volume.spec.name,
            volume.worker,
            state_kind(volume),
            records::encode(volume)?
        ],
    )?;
    Ok(())
}

fn put_volume(connection: &Connection, volume: &Volume) -> Result<(), StoreError> {
    let name = (volume.state != VolumeState::Removed).then_some(&volume.spec.name);
    connection.execute(
        UPDATE_VOLUME,
        params![
            volume.id,
            name,
            state_kind(volume),
            records::encode(volume)?
        ],
    )?;
    Ok(())
}

pub(crate) fn reservations(
    connection: &Connection,
    node: NodeId,
) -> Result<Reservations, StoreError> {
    let mut reserved = Reservations::default();
    for volume in records::list::<Volume>(connection, PENDING_RECORDS_ON_WORKER, [node])? {
        reserved.memory_mib = reserved
            .memory_mib
            .saturating_add(crate::volume::controller::RESERVATION_MIB);
        reserved.disk_bytes = reserved
            .disk_bytes
            .saturating_add(volume.spec.size_mib.saturating_mul(1024 * 1024));
    }
    Ok(reserved)
}

#[cfg(test)]
mod tests;
