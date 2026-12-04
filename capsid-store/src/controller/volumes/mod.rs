mod backups;
mod catalog;
mod moves;
mod sync;

use capsid_model::{
    NodeId,
    volume::{State, Volume},
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore, StoreError, Target, drain, failure, find_volume, management_reservations,
    receipts, records, resolve_mounts,
};
use capsid_placement::reservation::{Reservations, VOLUME_PROVISIONING_MEMORY_MIB};

const PENDING_RECORDS_ON_WORKER: &str =
    "SELECT record FROM volumes WHERE worker = ?1 AND state IN ('creating', 'deleting')";

const INSERT_VOLUME: &str = "INSERT INTO volumes (id, name, worker, state, record, project)
    VALUES (?1, ?2, ?3, json_extract(?4, '$.state.kind'), ?4, json_extract(?4, '$.project'))";

const UPDATE_VOLUME: &str = "UPDATE volumes SET name = ?2, state = json_extract(?3, '$.state.kind'), record = ?3 WHERE id = ?1";

fn insert_volume(connection: &Connection, volume: &Volume) -> Result<(), StoreError> {
    connection.execute(
        INSERT_VOLUME,
        params![
            volume.id,
            volume.spec.name,
            volume.worker,
            records::encode(volume)?
        ],
    )?;
    Ok(())
}

pub(crate) fn put_volume(connection: &Connection, volume: &Volume) -> Result<(), StoreError> {
    let name =
        (volume.state != State::Removed && volume.moving.is_none()).then_some(&volume.spec.name);
    connection.execute(
        UPDATE_VOLUME,
        params![volume.id, name, records::encode(volume)?],
    )?;
    Ok(())
}

pub fn reservations(connection: &Connection, node: NodeId) -> Result<Reservations, StoreError> {
    let mut reserved = Reservations::default();
    for volume in records::list::<Volume>(connection, PENDING_RECORDS_ON_WORKER, [node])? {
        reserved.memory_mib = reserved
            .memory_mib
            .saturating_add(VOLUME_PROVISIONING_MEMORY_MIB);
        reserved.disk_bytes = reserved
            .disk_bytes
            .saturating_add(volume.spec.size_mib.saturating_mul(1024 * 1024));
    }
    Ok(reserved)
}

#[cfg(test)]
mod tests;
