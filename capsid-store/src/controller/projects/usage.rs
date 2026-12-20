use std::collections::BTreeMap;

use capsid_core::units::MIB;
use capsid_database::{Result, records};
use capsid_model::{
    Instance, InstanceId, ProjectId, RequestId,
    checkpoint::{self, Checkpoint},
    gpu::Kind,
    project::{Limit, Usage},
    run::{self, RunIntent},
    volume::{self, Volume, backup::Backup},
    workload::{self, Workload},
};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore, buckets, datasets, durables, instances, kept_logs, ledgers,
        projects::quota, workloads::revision,
    },
    scope::{Scope, in_projects, in_scope},
};

// Children draw from their parent's budget, which the parent was charged for.
const INSTANCES: &str = concat!(
    "
    SELECT record FROM instances
    WHERE ",
    in_projects!("?1"),
    " AND state <> 'removed'
        AND creation_request NOT IN (SELECT l.request FROM workload_launches l
            JOIN guest_children g ON g.workload = l.workload)"
);

// Replicas the controller has yet to create are already promised.
const WORKLOADS: &str = concat!(
    "
    SELECT record FROM workload_records
    WHERE ",
    in_projects!("?1"),
    "
        AND id NOT IN (SELECT workload FROM guest_children)"
);

const RUNS: &str = concat!(
    "
    SELECT record FROM run_intents
    WHERE ",
    in_projects!("?1"),
    "
        AND request NOT IN (SELECT request FROM workload_launches)"
);

const VOLUMES: &str = concat!("SELECT record FROM volumes WHERE ", in_projects!("?1"));

const BACKUPS: &str = concat!(
    "
    SELECT record FROM volume_backups
    WHERE ",
    in_projects!("?1")
);

const CHECKPOINTS: &str = concat!(
    "
    SELECT record FROM checkpoints
    WHERE ",
    in_projects!("?1")
);

// The named records of `$table` in scope.
macro_rules! count_named {
    ($table:literal) => {
        concat!(
            "SELECT COUNT(*) FROM ",
            $table,
            " WHERE name IS NOT NULL AND (",
            in_scope!("?1"),
            ")"
        )
    };
}

// The live records a counted limit covers, in one project or, without one,
// across the cluster. A removed record gives up its name.
fn counted(limit: Limit) -> Option<&'static str> {
    Some(match limit {
        Limit::Networks => count_named!("private_networks"),
        Limit::Routes => count_named!("edge_routes"),
        Limit::ApiKeys => count_named!("api_keys"),
        Limit::Ledgers => count_named!("ledgers"),
        Limit::Buckets => count_named!("buckets"),
        Limit::Datasets => count_named!("datasets"),
        Limit::Pools => count_named!("sandbox_pools"),
        Limit::Functions => count_named!("functions"),
        Limit::DurableClasses => count_named!("durable_classes"),
        Limit::Scripts => count_named!("scripts"),
        Limit::Workloads => concat!(
            count_named!("workloads"),
            " AND id NOT IN (SELECT workload FROM job_group_members)"
        ),
        Limit::JobGroups => count_named!("job_groups"),
        Limit::Workspaces => count_named!("workspaces"),
        // A cluster token has no project and counts only toward the cluster.
        Limit::Tokens => concat!("SELECT COUNT(*) FROM api_tokens WHERE ", in_scope!("?1")),
        // Every project in the subtree, the subtree's own project included.
        Limit::Projects => "SELECT COUNT(*) FROM projects WHERE ?1 IS NULL OR ancestry GLOB ?1",
        Limit::Vcpus
        | Limit::MemoryMib
        | Limit::Gpus
        | Limit::Instances
        | Limit::DiskMib
        | Limit::SnapshotMib
        | Limit::DatasetMib
        | Limit::LogMib
        | Limit::DurableMib
        | Limit::LedgerMib
        | Limit::BucketMib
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
    } else {
        usage.add(&quota::kept(&instance.spec));
    }
}

pub(crate) fn held_gpus(instance: &Instance) -> u64 {
    let mut usage = Usage::default();
    instance_usage(&mut usage, instance);
    usage.gpus
}

// The GPUs of each kind that a subtree has, without those of one instance.
pub(crate) fn gpus_by_kind(
    connection: &Connection,
    project: ProjectId,
    without: Option<InstanceId>,
) -> Result<BTreeMap<Kind, u64>> {
    let mut kinds = BTreeMap::new();
    for instance in
        records::list::<Instance>(connection, INSTANCES, [Scope::Subtree(project).glob()])?
    {
        if Some(instance.id) == without {
            continue;
        }

        let held = held_gpus(&instance);
        if let Some(kind) = instance.gpu_kind
            && held > 0
        {
            *kinds.entry(kind).or_default() += held;
        }
    }
    Ok(kinds)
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
    for &limit in Limit::ALL {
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

    usage.dataset_mib = datasets::stored_mib(connection, scope)?;
    usage.log_mib = kept_logs::held_bytes(connection, scope)?.div_ceil(MIB);
    usage.durable_mib = durables::stored_mib(connection, scope)?;
    usage.ledger_mib = ledgers::stored_mib(connection, scope)?;
    usage.bucket_mib = buckets::stored_mib(connection, scope)?;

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
            (_, Some(manifest)) => {
                let copied = checkpoint
                    .copy
                    .as_ref()
                    .is_some_and(|copy| copy.node != checkpoint.holder);
                let places = if copied { 2 } else { 1 };
                usage.snapshot_mib += places * manifest.size_bytes().div_ceil(MIB);
            }
            (_, None) => {
                if let Some(instance) = instances::get(connection, checkpoint.instance)? {
                    usage.add(&quota::capture_estimate(
                        &instance.spec,
                        &checkpoint.volumes,
                    ));
                }
            }
        }
    }

    Ok(usage)
}

impl ControllerStore {
    pub fn project_usage(&self, project: ProjectId) -> Result<Usage> {
        usage(&self.connection, project)
    }
}
