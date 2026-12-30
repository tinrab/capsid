pub(crate) mod backups;
mod catalog;
pub(crate) mod growth;
pub(crate) mod keys;
mod moves;
pub(crate) mod references;
pub(crate) mod spares;
mod sync;
mod usage;

pub(crate) use backups::fail_backup;
pub use catalog::{ClaimedVolume, VolumeInput};
pub(crate) use catalog::{Fork, create_fork_volumes, in_scope};
pub use references::VolumeReferences;

use capsid_core::units::mib;
use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    CheckpointId, Name, NodeId, ProjectId, Runtime, VolumeId, VolumeMount, VolumeMountRequest,
    event::{Detail, Kind as EventKind},
    time::UnixMillis,
    volume::{Purpose, Source, State, Volume},
};
use capsid_placement::reservation::{Reservations, VOLUME_PROVISIONING_MEMORY_MIB};
use rusqlite::{Connection, params};

use crate::{
    controller::{events, relocations},
    named,
    scope::Scope,
};

const LIST_PENDING_ON_WORKER: &str = "
    SELECT record FROM volumes
    WHERE node = ?1
        AND (
            state IN ('creating', 'deleting')
            OR state = 'ready' AND json_extract(record, '$.growing') IS NOT NULL
        )";

const INSERT_VOLUME: &str = "
    INSERT INTO volumes (id, project, name, node, state, key, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";

const UPDATE_VOLUME: &str = "UPDATE volumes SET name = ?2, state = ?3, record = ?4 WHERE id = ?1";

named::named!(Volume {
    id: VolumeId,
    resource: Volume,
    table: "volumes"
});

impl events::Evented for Volume {
    const KIND: EventKind = EventKind::Volume;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.spec.name.to_string())
    }

    fn state(&self) -> String {
        self.state.kind().to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let mut details = Vec::new();
        if before.is_none_or(|before| before.worker != after.worker) {
            details.push(Detail::Worker {
                worker: after.worker,
            });
        }

        if after.nearly_full && before.is_some_and(|before| !before.nearly_full) {
            details.push(Detail::NearlyFull);
        }
        details
    }
}

pub(crate) fn find(connection: &Connection, id: VolumeId) -> Result<Volume> {
    named::find_id::<Volume>(connection, &id)
}

pub(crate) fn resolve_mounts(
    connection: &Connection,
    project: ProjectId,
    runtime: Runtime,
    mounts: &[VolumeMountRequest],
) -> Result<Vec<VolumeMount>> {
    resolve_filled_mounts(connection, project, runtime, mounts, None)
}

// Resolves `mounts`, of which the volumes that the restore of `filled` fills
// need not be ready yet.
fn resolve_filled_mounts(
    connection: &Connection,
    project: ProjectId,
    runtime: Runtime,
    mounts: &[VolumeMountRequest],
    filled: Option<CheckpointId>,
) -> Result<Vec<VolumeMount>> {
    VolumeMountRequest::validate_all(mounts)?;
    let mut selected = Vec::<VolumeMount>::new();
    for mount in mounts {
        let volume =
            named::find_named::<Volume>(connection, Scope::Project(project), &mount.volume)?;
        let filling = volume.state == State::Creating
            && matches!(volume.source, Some(Source::Checkpoint { id, .. }) if Some(id) == filled);
        if volume.state != State::Ready && !filling {
            return Err(StoreError::conflict(format!(
                "volume {} is not ready",
                volume.spec.name
            )));
        }

        // The sandbox of a spare that nothing travels with is asleep, and loses
        // its standby.
        let leaving = volume
            .moving
            .as_ref()
            .is_some_and(|moving| moving.purpose != Purpose::Spare);
        if leaving || relocations::carries(connection, volume.id)? {
            return Err(StoreError::busy(format!(
                "volume {} is moving to another worker",
                volume.spec.name
            )));
        }

        // The host's kernel mounts the disks of gVisor sandboxes, so none may come
        // from a VM, whose kernel writes what it likes to one.
        if volume.spec.runtime != runtime {
            return Err(StoreError::conflict(format!(
                "volume {} is for the {} runtime, not {runtime}; create another with `capsid volume create --runtime {runtime}`",
                volume.spec.name, volume.spec.runtime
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
    runtime: Runtime,
    mounts: &[VolumeMount],
    worker: NodeId,
    filled: Option<CheckpointId>,
) -> Result<()> {
    let requests: Vec<_> = mounts
        .iter()
        .map(|mount| VolumeMountRequest {
            volume: mount.volume.to_string(),
            target: mount.target.clone(),
            read_only: mount.read_only,
        })
        .collect();
    resolve_filled_mounts(connection, project, runtime, &requests, filled)?;
    for mount in mounts {
        let volume =
            named::find_named::<Volume>(connection, Scope::Project(project), mount.volume)?;
        if volume.worker != worker {
            return Err(StoreError::conflict(
                "a mounted volume is on another worker than the one selected",
            ));
        }
    }
    Ok(())
}

// A volume's name, unless another allocation has it or takes it over.
fn held_name(volume: &Volume) -> Option<&Name> {
    let given_up = volume
        .moving
        .as_ref()
        .is_some_and(|moving| moving.purpose != Purpose::Spare);
    (volume.state != State::Removed && !volume.spare && !given_up).then_some(&volume.spec.name)
}

fn insert_volume(connection: &Connection, volume: &Volume, now: UnixMillis) -> Result<()> {
    records::execute(
        connection,
        INSERT_VOLUME,
        params![
            volume.id,
            volume.project,
            held_name(volume),
            volume.worker,
            volume.state.kind().as_str(),
            keys::inherited(connection, volume)?,
            records::encode(volume)?
        ],
    )?;
    events::record(connection, None, volume, now)
}

pub(crate) fn update_volume(
    connection: &Connection,
    volume: &Volume,
    now: UnixMillis,
) -> Result<()> {
    let before: Option<Volume> = named::get_id(connection, &volume.id)?;
    if before.as_ref() == Some(volume) {
        return Ok(());
    }

    records::update(
        connection,
        UPDATE_VOLUME,
        params![
            volume.id,
            held_name(volume),
            volume.state.kind().as_str(),
            records::encode(volume)?
        ],
        Resource::Volume,
        volume.id,
    )?;
    events::record(connection, before.as_ref(), volume, now)
}

pub(crate) fn reservations(connection: &Connection, node: NodeId) -> Result<Reservations> {
    let mut reserved = Reservations::default();
    for volume in records::list::<Volume>(connection, LIST_PENDING_ON_WORKER, [node])? {
        if volume.state == State::Ready {
            reserved.disk_bytes = reserved
                .disk_bytes
                .saturating_add(growth::missing_bytes(&volume));
            continue;
        }

        // A fork's restore fills its copy of a volume, so no formatter runs.
        if !matches!(volume.source, Some(Source::Checkpoint { .. })) {
            reserved.memory_mib = reserved
                .memory_mib
                .saturating_add(VOLUME_PROVISIONING_MEMORY_MIB);
        }

        reserved.disk_bytes = reserved
            .disk_bytes
            .saturating_add(mib(volume.spec.size_mib));
    }
    Ok(reserved)
}

#[cfg(test)]
mod tests;
