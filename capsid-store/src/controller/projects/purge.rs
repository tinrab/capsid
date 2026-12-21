use std::{fmt::Display, num::NonZeroU64};

use capsid_database::{Result, StoreError, records};
use capsid_model::{
    BackupId, BucketId, CheckpointId, DatasetId, DesiredState, DurableClassId, DurableId,
    FunctionId, Instance, JobGroupId, KindId, LedgerId, NetworkId, ObservedState, OperationKind,
    PolicyReference, PoolId, ProjectId, RequestId, RouteId, ScriptId, VolumeId, WorkloadId,
    WorkspaceId,
    pool::{Change, ChangeRequest},
    project::Project,
    time::UnixMillis,
};
use rusqlite::{Connection, types::FromSql};
use uuid::Uuid;

use crate::{
    controller::{
        ControllerStore,
        projects::{delete, find, remaining, save},
    },
    scope::Scope,
};

const PENDING_RUNS: &str =
    "SELECT request FROM run_intents WHERE project = ?1 AND name IS NOT NULL";

const DURABLES: &str = "SELECT id FROM durables WHERE project = ?1 AND state <> 'removed'";

// A class goes once its sandboxes are gone.
const DURABLE_CLASSES: &str = "
    SELECT id FROM durable_classes c
    WHERE project = ?1 AND state <> 'removed'
        AND NOT EXISTS (SELECT 1 FROM durables d WHERE d.class = c.id AND d.state <> 'removed')";

const KINDS: &str = "SELECT id FROM kinds WHERE project = ?1";

const SCRIPTS: &str = "SELECT id FROM scripts WHERE project = ?1 AND state <> 'removed'";

const WORKLOADS: &str = "SELECT id FROM workloads WHERE project = ?1 AND state = 'active'";

const JOB_GROUPS: &str = "
    SELECT id FROM job_groups
    WHERE project = ?1 AND name IS NOT NULL AND json_extract(record, '$.state') <> 'removing'";

const POOLS: &str = "
    SELECT id FROM sandbox_pools
    WHERE project = ?1 AND name IS NOT NULL AND json_extract(record, '$.state') <> 'removing'";

const FUNCTIONS: &str = "
    SELECT id FROM functions
    WHERE project = ?1 AND name IS NOT NULL AND json_extract(record, '$.state') <> 'removing'";

const CHECKPOINTS: &str =
    "SELECT id FROM checkpoints WHERE project = ?1 AND state NOT IN ('deleting', 'deleted')";

const INSTANCES: &str = "SELECT record FROM instances WHERE project = ?1 AND state <> 'removed'";

const WORKSPACES: &str =
    "SELECT id FROM workspaces WHERE project = ?1 AND state NOT IN ('deleting', 'removed')";

const BACKUPS: &str = "SELECT id FROM volume_backups WHERE project = ?1";

const VOLUMES: &str =
    "SELECT id FROM volumes WHERE project = ?1 AND state NOT IN ('deleting', 'removed')";

const DATASETS: &str = "SELECT id FROM datasets WHERE project = ?1";

const LEDGERS: &str = "SELECT id FROM ledgers WHERE project = ?1 AND name IS NOT NULL";

const BUCKETS: &str = "SELECT id FROM buckets WHERE project = ?1";

const NETWORKS: &str = "SELECT id FROM private_networks WHERE project = ?1 AND name IS NOT NULL";

const EGRESS: &str =
    "SELECT id, revision FROM egress_catalog WHERE project = ?1 AND name IS NOT NULL";

const ROUTES: &str = "SELECT id FROM edge_routes WHERE project = ?1";

const ISSUERS: &str = "SELECT name FROM issuers WHERE project = ?1";

const SECRETS: &str = "SELECT name FROM managed_secrets WHERE project = ?1";

const KMS_KEYS: &str = "SELECT name FROM kms_keys WHERE project = ?1";

const AUTHORITIES: &str = "SELECT name FROM authorities WHERE project = ?1";

// The first refusal of a pass, which the project shows until a pass ends
// without one.
#[derive(Default)]
struct Refusals(Option<String>);

impl Refusals {
    fn note<T>(&mut self, what: impl Display, result: Result<T>) {
        match result {
            Ok(_) => {}
            Err(error) if error.is_not_found() => {}
            Err(error) => {
                if self.0.is_none() {
                    self.0 = Some(format!("{what}: {error}"));
                }
            }
        }
    }
}

impl ControllerStore {
    // Asks for the removal of what is left in each project being purged, in
    // an order that lets each removal's own checks pass, and removes a project
    // once nothing is left in it. A removal the store refuses is asked for
    // again on the next pass. Returns the projects removed.
    pub fn advance_project_removals(&mut self, now: UnixMillis) -> Result<Vec<Project>> {
        let scope = self.scope;
        let mut removed = Vec::new();
        for project in self.list_removing_projects()? {
            self.set_scope(Scope::Project(project.id));
            let advanced = self.advance_removal(&project, now);
            self.set_scope(scope);
            if let Some(project) = advanced? {
                removed.push(project);
            }
        }
        Ok(removed)
    }

    fn advance_removal(&mut self, project: &Project, now: UnixMillis) -> Result<Option<Project>> {
        let Some(removal) = &project.removal else {
            return Ok(None);
        };

        let parent = removal.request_id;
        let step = |kind: &str, id: &dyn Display, action: &str| {
            RequestId::derived(parent, &format!("{kind}/{id}/{action}"))
        };
        let id = project.id;
        let mut refusals = Refusals::default();
        for run in ids::<RequestId>(&self.connection, PENDING_RUNS, id)? {
            refusals.note(format_args!("run {run}"), self.cancel_run(run));
        }

        for durable in ids::<DurableId>(&self.connection, DURABLES, id)? {
            refusals.note(
                format_args!("durable sandbox {durable}"),
                self.remove_durable_by_id(durable),
            );
        }

        for class in ids::<DurableClassId>(&self.connection, DURABLE_CLASSES, id)? {
            refusals.note(
                format_args!("durable class {class}"),
                self.remove_durable_class(&class.to_string()),
            );
        }

        // A kind's script lets its objects go before the kind and the script
        // go, so objects come first.
        refusals.note("objects", self.remove_project_objects(id, now));
        for kind in ids::<KindId>(&self.connection, KINDS, id)? {
            refusals.note(format_args!("kind {kind}"), self.remove_kind_by_id(kind));
        }

        for script in ids::<ScriptId>(&self.connection, SCRIPTS, id)? {
            refusals.note(
                format_args!("script {script}"),
                self.remove_script(&script.to_string()),
            );
        }

        for workload in ids::<WorkloadId>(&self.connection, WORKLOADS, id)? {
            let request = step("workload", &workload, "remove");
            refusals.note(
                format_args!("workload {workload}"),
                self.remove_workload(workload, request, false, now),
            );
        }

        for group in ids::<JobGroupId>(&self.connection, JOB_GROUPS, id)? {
            let request = step("job_group", &group, "remove");
            refusals.note(
                format_args!("job group {group}"),
                self.remove_job_group(group, request),
            );
        }

        for pool in ids::<PoolId>(&self.connection, POOLS, id)? {
            let change = ChangeRequest {
                request_id: step("pool", &pool, "remove"),
                change: Change::Remove { force: true },
            };
            refusals.note(format_args!("pool {pool}"), self.put_pool(pool, change));
        }

        for function in ids::<FunctionId>(&self.connection, FUNCTIONS, id)? {
            refusals.note(
                format_args!("function {function}"),
                self.remove_function(function, UnixMillis::now()),
            );
        }

        // A checkpoint keeps its instance from being removed.
        for checkpoint in ids::<CheckpointId>(&self.connection, CHECKPOINTS, id)? {
            let request = step("checkpoint", &checkpoint, "remove");
            refusals.note(
                format_args!("checkpoint {checkpoint}"),
                self.remove_checkpoint(checkpoint, request),
            );
        }

        let instances: Vec<Instance> = records::list(&self.connection, INSTANCES, [id])?;
        for instance in instances {
            if instance.desired == DesiredState::Absent {
                continue;
            }

            let (action, label) = match (&instance.observed, instance.desired) {
                (ObservedState::Stopped { .. } | ObservedState::Failed { .. }, _)
                | (_, DesiredState::Stopped) => (OperationKind::Remove, "remove"),
                _ => (OperationKind::Stop, "stop"),
            };
            let request = step("instance", &instance.id, label);
            refusals.note(
                format_args!("instance {}", instance.spec.name),
                self.service_request(instance.id, request, action),
            );
        }

        for workspace in ids::<WorkspaceId>(&self.connection, WORKSPACES, id)? {
            let request = step("workspace", &workspace, "remove");
            refusals.note(
                format_args!("workspace {workspace}"),
                self.remove_workspace(workspace, request),
            );
        }

        for backup in ids::<BackupId>(&self.connection, BACKUPS, id)? {
            let request = step("backup", &backup, "remove");
            refusals.note(
                format_args!("backup {backup}"),
                self.remove_backup(backup, request),
            );
        }

        for volume in ids::<VolumeId>(&self.connection, VOLUMES, id)? {
            let request = step("volume", &volume, "remove");
            refusals.note(
                format_args!("volume {volume}"),
                self.remove_volume(volume, request),
            );
        }

        for dataset in ids::<DatasetId>(&self.connection, DATASETS, id)? {
            refusals.note(
                format_args!("dataset {dataset}"),
                self.remove_dataset(dataset, None),
            );
        }

        for ledger in ids::<LedgerId>(&self.connection, LEDGERS, id)? {
            let request = step("ledger", &ledger, "remove");
            refusals.note(
                format_args!("ledger {ledger}"),
                self.remove_ledger(ledger, request),
            );
        }

        for bucket in ids::<BucketId>(&self.connection, BUCKETS, id)? {
            let request = step("bucket", &bucket, "remove");
            refusals.note(
                format_args!("bucket {bucket}"),
                self.remove_bucket(bucket, request),
            );
        }

        for network in ids::<NetworkId>(&self.connection, NETWORKS, id)? {
            let request = step("network", &network, "remove");
            refusals.note(
                format_args!("private network {network}"),
                self.remove_private_network(network, request),
            );
        }

        for reference in egress_policies(&self.connection, id)? {
            let request = step("egress", &reference, "remove");
            refusals.note(
                format_args!("egress policy {}", reference.id),
                self.remove_egress(request, reference),
            );
        }

        for route in ids::<RouteId>(&self.connection, ROUTES, id)? {
            refusals.note(format_args!("route {route}"), self.remove_route(route));
        }

        // An issuer holds its admin secret until its users are revoked.
        for name in ids::<String>(&self.connection, ISSUERS, id)? {
            refusals.note(format_args!("issuer {name}"), self.remove_issuer(&name));
        }

        for name in ids::<String>(&self.connection, SECRETS, id)? {
            refusals.note(format_args!("secret {name}"), self.remove_secret(&name));
        }

        for name in ids::<String>(&self.connection, KMS_KEYS, id)? {
            refusals.note(format_args!("KMS key {name}"), self.remove_kms_key(&name));
        }

        for name in ids::<String>(&self.connection, AUTHORITIES, id)? {
            refusals.note(
                format_args!("certificate authority {name}"),
                self.remove_ca(&name),
            );
        }

        self.settle_removal(id, refusals.0)
    }

    // Removes the project once nothing is left in it; otherwise records why
    // the pass could not remove everything.
    fn settle_removal(
        &mut self,
        project: ProjectId,
        blocked: Option<String>,
    ) -> Result<Option<Project>> {
        let tx = self.connection.write()?;
        let mut current = find(&tx, project)?;
        if remaining(&tx, project)?.is_empty() {
            delete(&tx, project)?;
            tx.commit()?;
            return Ok(Some(current));
        }

        let Some(removal) = &mut current.removal else {
            return Ok(None);
        };
        if removal.blocked != blocked {
            removal.blocked = blocked;
            save(&tx, &current)?;
            tx.commit()?;
        }
        Ok(None)
    }
}

fn ids<T: FromSql>(connection: &Connection, sql: &str, project: ProjectId) -> Result<Vec<T>> {
    records::values(connection, sql, [project])
}

fn egress_policies(connection: &Connection, project: ProjectId) -> Result<Vec<PolicyReference>> {
    let rows: Vec<(String, u64)> = records::rows(connection, EGRESS, [project], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    rows.into_iter()
        .map(|(id, revision)| {
            let id = Uuid::parse_str(&id)
                .map_err(|_| StoreError::corrupt("stored egress policy ID is corrupt"))?;
            let revision = NonZeroU64::new(revision)
                .ok_or_else(|| StoreError::corrupt("stored egress policy revision is corrupt"))?;
            Ok(PolicyReference { id, revision })
        })
        .collect()
}
