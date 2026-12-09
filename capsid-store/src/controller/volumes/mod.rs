mod backups;
mod catalog;
mod moves;
mod sync;

pub use catalog::VolumeReferences;

use capsid_core::units::mib;
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    NodeId, ProjectId, VolumeId, VolumeMount, VolumeMountRequest,
    time::UnixMillis,
    volume::{State, Volume},
};
use capsid_placement::reservation::{Reservations, VOLUME_PROVISIONING_MEMORY_MIB};
use rusqlite::{Connection, params};

use crate::{
    controller::events,
    named::{self, Named},
    scope::Scope,
};

const PENDING_RECORDS_ON_WORKER: &str =
    "SELECT record FROM volumes WHERE worker = ?1 AND state IN ('creating', 'deleting')";

const INSERT_VOLUME: &str = "INSERT INTO volumes (id, name, worker, state, record, project)
    VALUES (?1, ?2, ?3, json_extract(?4, '$.state.kind'), ?4, json_extract(?4, '$.project'))";

const UPDATE_VOLUME: &str = "UPDATE volumes SET name = ?2, state = json_extract(?3, '$.state.kind'), record = ?3 WHERE id = ?1";

impl Named for Volume {
    type Id = VolumeId;

    const RESOURCE: Resource = Resource::Volume;

    const BY_ID: &'static str = "
        SELECT record FROM volumes
        WHERE id = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";

    const BY_NAME: &'static str = "
        SELECT record FROM volumes
        WHERE name = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";
}

pub(crate) fn find_volume(
    connection: &Connection,
    scope: Scope,
    target: impl Into<Target<VolumeId>>,
) -> Result<Volume> {
    named::find_named(connection, scope, target)
}

pub(crate) fn resolve_mounts(
    connection: &Connection,
    project: ProjectId,
    mounts: &[VolumeMountRequest],
) -> Result<Vec<VolumeMount>> {
    VolumeMountRequest::validate_all(mounts)?;
    let mut selected = Vec::<VolumeMount>::new();
    for mount in mounts {
        let volume = find_volume(connection, Scope::Project(project), &mount.volume)?;
        if volume.state != State::Ready {
            return Err(StoreError::conflict(format!(
                "volume {} is not ready",
                volume.spec.name
            )));
        }

        if selected.iter().any(|old| old.volume == volume.id) {
            return Err(StoreError::conflict(
                "a volume cannot be attached twice, including through name and ID aliases",
            ));
        }

        selected.push(VolumeMount {
            volume: volume.id,
            target: mount.target.clone(),
            read_only: mount.read_only,
        });
    }
    Ok(selected)
}

pub(crate) fn validate_placed_mounts(
    connection: &Connection,
    project: ProjectId,
    mounts: &[VolumeMount],
    worker: Option<NodeId>,
) -> Result<()> {
    let requests: Vec<_> = mounts
        .iter()
        .map(|mount| VolumeMountRequest {
            volume: mount.volume.to_string(),
            target: mount.target.clone(),
            read_only: mount.read_only,
        })
        .collect();
    resolve_mounts(connection, project, &requests)?;
    for mount in mounts {
        let volume = find_volume(connection, Scope::Project(project), mount.volume)?;
        if volume.worker != worker {
            return Err(StoreError::conflict(
                "volume storage belongs to a different node than the selected execution target",
            ));
        }
    }
    Ok(())
}

fn insert_volume(connection: &Connection, volume: &Volume) -> Result<()> {
    records::execute(
        connection,
        INSERT_VOLUME,
        params![
            volume.id,
            volume.spec.name,
            volume.worker,
            records::encode(volume)?
        ],
    )?;
    events::volume(connection, None, volume, UnixMillis::now())
}

pub(crate) fn update_volume(connection: &Connection, volume: &Volume) -> Result<()> {
    let before: Option<Volume> = named::get_id(connection, &volume.id)?;
    if before.as_ref() == Some(volume) {
        return Ok(());
    }

    let name =
        (volume.state != State::Removed && volume.moving.is_none()).then_some(&volume.spec.name);
    records::update(
        connection,
        UPDATE_VOLUME,
        params![volume.id, name, records::encode(volume)?],
        Resource::Volume,
        volume.id,
    )?;
    events::volume(connection, before.as_ref(), volume, UnixMillis::now())
}

pub(crate) fn reservations(connection: &Connection, node: NodeId) -> Result<Reservations> {
    let mut reserved = Reservations::default();
    for volume in records::list::<Volume>(connection, PENDING_RECORDS_ON_WORKER, [node])? {
        reserved.memory_mib = reserved
            .memory_mib
            .saturating_add(VOLUME_PROVISIONING_MEMORY_MIB);
        reserved.disk_bytes = reserved
            .disk_bytes
            .saturating_add(mib(volume.spec.size_mib));
    }
    Ok(reserved)
}

#[cfg(test)]
mod tests;
