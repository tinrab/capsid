use capsid_database::{StoreError, records};
use capsid_model::{
    Instance, ProjectId, RequestId,
    checkpoint::{self, Checkpoint},
    project::Usage,
    run::{self, RunIntent},
    template::{self, Template},
    volume::{self, Volume, backup::Backup},
    workload::{self, Workload},
};
use rusqlite::Connection;

use crate::controller::{
    projects::{
        ControllerStore,
        quota::{self, MIB},
    },
    workloads::revision,
};

// Children draw from their parent's budget, which the parent was charged for.
const INSTANCES: &str = "
    SELECT record FROM instances
    WHERE project = ?1 AND state <> 'removed'
        AND creation_request NOT IN (SELECT l.request FROM workload_launches l
            JOIN guest_children g ON g.workload = l.workload)";

const INSTANCE: &str = "SELECT record FROM instances WHERE id = ?1";

// Replicas the controller has yet to create are already promised.
const WORKLOADS: &str = "
    SELECT record FROM workloads
    WHERE project = ?1 AND id NOT IN (SELECT workload FROM guest_children)";

const RUNS: &str = "
    SELECT record FROM run_intents
    WHERE project = ?1 AND request NOT IN (SELECT request FROM workload_launches)";

const VOLUMES: &str = "SELECT record FROM volumes WHERE project = ?1";

const BACKUPS: &str = "SELECT record FROM volume_backups WHERE project = ?1";

const CHECKPOINTS: &str = "SELECT record FROM checkpoints WHERE project = ?1";

const TEMPLATES: &str = "SELECT record FROM templates WHERE project = ?1";

fn instance_usage(usage: &mut Usage, instance: &Instance) {
    usage.instances += 1;
    usage.disk_mib += u64::from(instance.spec.resources.writable_mib);
    if quota::counts_running(instance) {
        usage.add(&quota::running(&instance.spec));
    }
}

pub(crate) fn usage(connection: &Connection, project: ProjectId) -> Result<Usage, StoreError> {
    usage_except(connection, project, None)
}

// The project's usage, leaving out the pending replica that `launch` creates.
pub(crate) fn usage_except(
    connection: &Connection,
    project: ProjectId,
    launch: Option<RequestId>,
) -> Result<Usage, StoreError> {
    let mut usage = Usage::default();
    for instance in records::list::<Instance>(connection, INSTANCES, [project])? {
        instance_usage(&mut usage, &instance);
    }

    for intent in records::list::<RunIntent>(connection, RUNS, [project])? {
        if matches!(intent.state, run::State::Pending { .. }) && Some(intent.request_id) != launch {
            usage.add(&quota::replicas(&intent.run.launch, 1));
        }
    }

    for workload in records::list::<Workload>(connection, WORKLOADS, [project])? {
        for replica in &workload.replicas {
            if replica.state == workload::State::Pending && Some(replica.run_request) != launch {
                let revision = revision(connection, replica.revision)?;
                usage.add(&quota::replicas(&revision.spec.launch, 1));
            }
        }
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
        match (&checkpoint.state, &checkpoint.manifest) {
            (checkpoint::State::Deleted | checkpoint::State::Failed { .. }, _) => {}
            (_, Some(manifest)) => usage.snapshot_mib += manifest.stored_bytes().div_ceil(MIB),
            (_, None) => {
                if let Some(instance) =
                    records::get::<Instance>(connection, INSTANCE, [checkpoint.instance])?
                {
                    usage.add(&quota::capture_estimate(&instance.spec));
                }
            }
        }
    }

    for template in records::list::<Template>(connection, TEMPLATES, [project])? {
        if !matches!(
            template.state,
            template::State::Deleted | template::State::Failed { .. }
        ) {
            // A captured template stores only its private disk; the kernel,
            // runtime, and application disk belong to its image.
            let bytes = template
                .manifest
                .as_ref()
                .map_or(template.reserved_bytes, |manifest| {
                    manifest.private_disk.size_bytes
                });
            usage.snapshot_mib += bytes.div_ceil(MIB);
        }
    }
    Ok(usage)
}

impl ControllerStore {
    pub fn project_usage(&self, project: ProjectId) -> Result<Usage, StoreError> {
        usage(&self.connection, project)
    }
}
