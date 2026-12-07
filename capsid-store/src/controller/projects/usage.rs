use capsid_database::{Result, records};
use capsid_model::{
    Instance, MIB, ProjectId, RequestId,
    checkpoint::{self, Checkpoint},
    project::{Limit, Usage},
    run::{self, RunIntent},
    template::{self, Template},
    volume::{self, Volume, backup::Backup},
    workload::{self, Workload},
};
use rusqlite::Connection;

use crate::{
    controller::{ControllerStore, projects::quota, workloads::revision},
    scope::Scope,
};

// Children draw from their parent's budget, which the parent was charged for.
const INSTANCES: &str = "
    SELECT record FROM instances
    WHERE project IN (SELECT id FROM projects WHERE ancestry GLOB ?1) AND state <> 'removed'
        AND creation_request NOT IN (SELECT l.request FROM workload_launches l
            JOIN guest_children g ON g.workload = l.workload)";

const INSTANCE: &str = "SELECT record FROM instances WHERE id = ?1";

// Replicas the controller has yet to create are already promised.
const WORKLOADS: &str = "
    SELECT record FROM workloads
    WHERE project IN (SELECT id FROM projects WHERE ancestry GLOB ?1)
        AND id NOT IN (SELECT workload FROM guest_children)";

const RUNS: &str = "
    SELECT record FROM run_intents
    WHERE project IN (SELECT id FROM projects WHERE ancestry GLOB ?1)
        AND request NOT IN (SELECT request FROM workload_launches)";

const VOLUMES: &str =
    "SELECT record FROM volumes WHERE project IN (SELECT id FROM projects WHERE ancestry GLOB ?1)";

const BACKUPS: &str = "
    SELECT record FROM volume_backups
    WHERE project IN (SELECT id FROM projects WHERE ancestry GLOB ?1)";

const CHECKPOINTS: &str = "
    SELECT record FROM checkpoints
    WHERE project IN (SELECT id FROM projects WHERE ancestry GLOB ?1)";

const TEMPLATES: &str = "
    SELECT record FROM templates
    WHERE project IN (SELECT id FROM projects WHERE ancestry GLOB ?1)";

// The live records a counted limit covers, in one project or, without one,
// across the cluster. A removed record gives up its name.
fn counted(limit: Limit) -> Option<&'static str> {
    Some(match limit {
        Limit::Networks => {
            "SELECT COUNT(*) FROM private_networks
            WHERE name IS NOT NULL
                AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))"
        }
        Limit::Ledgers => {
            "SELECT COUNT(*) FROM ledgers
            WHERE name IS NOT NULL
                AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))"
        }
        Limit::Pools => {
            "SELECT COUNT(*) FROM sandbox_pools
            WHERE name IS NOT NULL
                AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))"
        }
        Limit::DurableClasses => {
            "SELECT COUNT(*) FROM durable_classes
            WHERE name IS NOT NULL
                AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))"
        }
        Limit::Scripts => {
            "SELECT COUNT(*) FROM scripts
            WHERE name IS NOT NULL
                AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))"
        }
        Limit::Workloads => {
            "SELECT COUNT(*) FROM workloads
            WHERE name IS NOT NULL
                AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))"
        }
        Limit::JobGroups => {
            "SELECT COUNT(*) FROM job_groups
            WHERE name IS NOT NULL
                AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))"
        }
        // A template's name is optional, so its state tells a live one.
        Limit::Templates => {
            "SELECT COUNT(*) FROM templates
            WHERE state <> 'deleted'
                AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))"
        }
        Limit::Workspaces => {
            "SELECT COUNT(*) FROM workspaces
            WHERE name IS NOT NULL
                AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))"
        }
        // A cluster token has no project and counts only toward the cluster.
        Limit::Tokens => {
            "SELECT COUNT(*) FROM api_tokens
            WHERE ?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1)"
        }
        // Every project in the subtree, the subtree's own project included.
        Limit::Projects => "SELECT COUNT(*) FROM projects WHERE ?1 IS NULL OR ancestry GLOB ?1",
        Limit::Vcpus
        | Limit::MemoryMib
        | Limit::Gpus
        | Limit::Instances
        | Limit::DiskMib
        | Limit::SnapshotMib
        | Limit::Sessions => return None,
    })
}

// What the projects in `scope` hold of a counted limit. A subtree's
// `projects` leaves out its own project, which its parent counts.
pub(crate) fn count(connection: &Connection, scope: Scope, limit: Limit) -> Result<u64> {
    let Some(query) = counted(limit) else {
        return Ok(0);
    };

    let counted = records::count(connection, query, [scope.glob()])?;
    Ok(match (limit, scope) {
        (Limit::Projects, Scope::Subtree(_)) => counted.saturating_sub(1),
        _ => counted,
    })
}

fn instance_usage(usage: &mut Usage, instance: &Instance) {
    usage.instances += 1;
    usage.disk_mib += u64::from(instance.spec.resources.writable_mib);
    if quota::counts_running(instance) {
        usage.add(&quota::running(&instance.spec));
    }
}

// What the project and every project below it hold.
pub(crate) fn usage(connection: &Connection, project: ProjectId) -> Result<Usage> {
    usage_except(connection, project, None)
}

// The subtree's usage, leaving out the pending replica that `launch` creates.
pub(crate) fn usage_except(
    connection: &Connection,
    project: ProjectId,
    launch: Option<RequestId>,
) -> Result<Usage> {
    let scope = Scope::Subtree(project);
    let mut usage = Usage::default();
    for limit in Limit::ALL {
        if counted(limit).is_some() {
            usage.set(limit, count(connection, scope, limit)?);
        }
    }

    let glob = &scope.glob();

    for instance in records::list::<Instance>(connection, INSTANCES, [glob])? {
        instance_usage(&mut usage, &instance);
    }

    for intent in records::list::<RunIntent>(connection, RUNS, [glob])? {
        if matches!(intent.state, run::State::Pending { .. }) && Some(intent.request_id) != launch {
            usage.add(&quota::replicas(&intent.run.launch, 1));
        }
    }

    for workload in records::list::<Workload>(connection, WORKLOADS, [glob])? {
        for replica in &workload.replicas {
            if replica.state == workload::State::Pending && Some(replica.run_request) != launch {
                let revision = revision(connection, replica.revision)?;
                usage.add(&quota::replicas(&revision.spec.launch, 1));
            }
        }
    }

    for volume in records::list::<Volume>(connection, VOLUMES, [glob])? {
        if !matches!(volume.state, volume::State::Removed | volume::State::Lost) {
            usage.disk_mib += volume.spec.size_mib;
        }
    }

    for backup in records::list::<Backup>(connection, BACKUPS, [glob])? {
        usage.snapshot_mib += backup.spec.size_mib;
    }

    for checkpoint in records::list::<Checkpoint>(connection, CHECKPOINTS, [glob])? {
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

    for template in records::list::<Template>(connection, TEMPLATES, [glob])? {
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
    pub fn project_usage(&self, project: ProjectId) -> Result<Usage> {
        usage(&self.connection, project)
    }
}
