use capsid_database::{Result, records};
use capsid_model::{
    DesiredState, InstanceId, RequestId, Runtime, VolumeId, WorkloadId, WorkspaceId,
    volume::{State, Volume},
};
use rusqlite::Connection;

use crate::controller::{ControllerStore, instances, workloads};

const LIST_MOUNTING_INSTANCES: &str = "
    SELECT id FROM instances
    WHERE name IS NOT NULL AND EXISTS (
        SELECT 1 FROM json_each(record, '$.spec.mounts') WHERE json_extract(value, '$.volume') = ?1)
    ORDER BY rowid";

const LIST_MOUNTING_RUNS: &str = "
    SELECT request FROM run_intents
    WHERE name IS NOT NULL AND EXISTS (
        SELECT 1 FROM json_each(record, '$.mounts') WHERE json_extract(value, '$.volume') = ?1)
    ORDER BY rowid";

const LIST_WORKSPACES_ON: &str =
    "SELECT id FROM workspaces WHERE volume = ?1 AND state <> 'removed' ORDER BY rowid";

// Any revision of a live workload counts, since a rollback can return to it.
const LIST_MOUNTING_WORKLOADS: &str = "
    SELECT id FROM workloads
    WHERE name IS NOT NULL AND EXISTS (
        SELECT 1 FROM workload_revisions revision, json_each(revision.record, '$.mounts') mount
        WHERE revision.workload = workloads.id
            AND json_extract(mount.value, '$.volume') = ?1)
    ORDER BY rowid";

// What names a volume by its ID and keeps it from going.
pub struct VolumeReferences {
    pub instances: Vec<InstanceId>,

    pub runs: Vec<RequestId>,

    pub workspaces: Vec<WorkspaceId>,

    pub workloads: Vec<WorkloadId>,
}

impl VolumeReferences {
    // Whether anything but the instances names the volume, and the service that
    // a sandbox which goes with it belongs to.
    pub(crate) fn beyond_instances(&self, service: Option<WorkloadId>) -> bool {
        !self.runs.is_empty()
            || !self.workspaces.is_empty()
            || self
                .workloads
                .iter()
                .any(|workload| Some(*workload) != service)
    }
}

pub(crate) fn references(connection: &Connection, volume: VolumeId) -> Result<VolumeReferences> {
    Ok(VolumeReferences {
        instances: records::values(connection, LIST_MOUNTING_INSTANCES, [volume])?,
        runs: records::values(connection, LIST_MOUNTING_RUNS, [volume])?,
        workspaces: records::values(connection, LIST_WORKSPACES_ON, [volume])?,
        workloads: records::values(connection, LIST_MOUNTING_WORKLOADS, [volume])?,
    })
}

// The service that the instance is a replica of.
pub(crate) fn service_of(
    connection: &Connection,
    instance: Option<InstanceId>,
) -> Result<Option<WorkloadId>> {
    let Some(instance) = instance else {
        return Ok(None);
    };
    Ok(workloads::get_owner(connection, instance)?.map(|workload| workload.id))
}

// Whether a volume can move: ready on a worker, not moving, and named by
// nothing that would follow its identifier, except the stopped sandbox that
// moves with it.
pub(crate) fn movable(
    connection: &Connection,
    volume: &Volume,
    mounted_by: Option<InstanceId>,
) -> Result<bool> {
    Ok(volume.state == State::Ready
        && volume.moving.is_none()
        && !volume.spare
        && volume.spec.runtime != Runtime::Docker
        && unshared(connection, volume.id, mounted_by)?)
}

// Whether nothing refers to a volume but the stopped sandbox that moves with
// it, and that sandbox's service.
pub(crate) fn unshared(
    connection: &Connection,
    volume: VolumeId,
    mounted_by: Option<InstanceId>,
) -> Result<bool> {
    if let Some(id) = mounted_by {
        let instance = instances::find(connection, id)?;
        if instance.desired == DesiredState::Running || !instance.observed.ended() {
            return Ok(false);
        }
    }
    Ok(!wanted_elsewhere(connection, volume, mounted_by)?)
}

// Whether anything refers to a volume but the sandbox that goes with it, and
// that sandbox's service.
pub(crate) fn wanted_elsewhere(
    connection: &Connection,
    volume: VolumeId,
    mounted_by: Option<InstanceId>,
) -> Result<bool> {
    let service = service_of(connection, mounted_by)?;
    let references = references(connection, volume)?;
    for id in &references.instances {
        if Some(*id) == mounted_by {
            continue;
        }

        // An ended replica of the same service gives the volume up.
        let ended = instances::find(connection, *id)?.observed.ended();
        if service.is_none() || !ended || service_of(connection, Some(*id))? != service {
            return Ok(true);
        }
    }
    Ok(references.beyond_instances(service))
}

impl ControllerStore {
    pub fn volume_references(&self, volume: VolumeId) -> Result<VolumeReferences> {
        let tx = self.connection.snapshot()?;
        references(&tx, volume)
    }
}
