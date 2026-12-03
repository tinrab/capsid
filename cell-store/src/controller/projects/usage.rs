use cell_model::{
    DesiredState, Instance, ObservedState, ProjectId,
    checkpoint::{self, Checkpoint},
    project::Usage,
    template::{self, Template},
    volume::{self, Volume, backup::Backup},
};
use rusqlite::Connection;

use super::ControllerStore;
use crate::{StoreError, records};

// Children draw from their parent's budget, which the parent was charged for.
const INSTANCES: &str = "
    SELECT record FROM instances
    WHERE project = ?1 AND state <> 'removed'
        AND (json_extract(record, '$.publisher') IS NULL
            OR json_extract(record, '$.publisher') NOT IN (SELECT workload FROM guest_children))";

const VOLUMES: &str = "SELECT record FROM volumes WHERE project = ?1";

const BACKUPS: &str = "SELECT record FROM volume_backups WHERE project = ?1";

const CHECKPOINTS: &str = "SELECT record FROM checkpoints WHERE project = ?1";

const TEMPLATES: &str = "SELECT record FROM templates WHERE project = ?1";

const MIB: u64 = 1024 * 1024;

fn instance_usage(usage: &mut Usage, instance: &Instance) {
    let resources = &instance.spec.resources;
    usage.instances += 1;
    usage.disk_mib += u64::from(resources.writable_mib);
    let running = instance.desired == DesiredState::Running
        || matches!(instance.observed, ObservedState::Running { .. });
    if running {
        let (vcpus, memory_mib) = instance
            .spec
            .children
            .as_ref()
            .map_or((0, 0), |budget| (budget.vcpus, budget.memory_mib));
        usage.vcpus += u64::from(resources.vcpus) + u64::from(vcpus);
        usage.memory_mib += u64::from(resources.memory_mib) + u64::from(memory_mib);
        usage.gpus += u64::from(resources.gpus);
    }
}

pub(crate) fn usage(connection: &Connection, project: ProjectId) -> Result<Usage, StoreError> {
    let mut usage = Usage::default();
    for instance in records::list::<Instance>(connection, INSTANCES, [project])? {
        instance_usage(&mut usage, &instance);
    }

    for volume in records::list::<Volume>(connection, VOLUMES, [project])? {
        if !matches!(volume.state, volume::State::Removed | volume::State::Lost) {
            usage.disk_mib += volume.spec.size_mib;
        }
    }

    for backup in records::list::<Backup>(connection, BACKUPS, [project])? {
        usage.snapshot_mib += backup.spec.size_mib;
    }

    for checkpoint in records::list::<Checkpoint>(connection, CHECKPOINTS, [project])? {
        if !matches!(
            checkpoint.state,
            checkpoint::State::Deleted | checkpoint::State::Failed { .. }
        ) {
            usage.snapshot_mib += checkpoint
                .manifest
                .as_ref()
                .map_or(0, |manifest| manifest.stored_bytes().div_ceil(MIB));
        }
    }

    for template in records::list::<Template>(connection, TEMPLATES, [project])? {
        if !matches!(
            template.state,
            template::State::Deleted | template::State::Failed { .. }
        ) {
            usage.snapshot_mib += template.reserved_bytes.div_ceil(MIB);
        }
    }
    Ok(usage)
}

impl ControllerStore {
    pub fn project_usage(&self, project: ProjectId) -> Result<Usage, StoreError> {
        usage(&self.connection, project)
    }
}
