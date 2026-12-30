use capsid_core::ErrorReport as _;
use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    AuthorityId, BackupId, BucketId, CheckpointId, DatasetId, DesiredState, DurableClassId,
    DurableId, FunctionId, Instance, IssuerId, JobGroupId, KindId, KmsKeyId, LedgerId, NetworkId,
    OperationKind, PolicyReference, PoolId, ProjectId, RequestId, RouteId, ScriptId, VolumeId,
    WorkloadId, WorkspaceId,
    access::ObjectKind,
    api::Dependents,
    pool::{Change, ChangeRequest},
    time::UnixMillis,
};
use rusqlite::{Connection, params, types::FromSql};

use crate::{controller::ControllerStore, scope::in_scope};

// The records of one kind that a role is granted on, or that a route names.
pub(crate) struct Record {
    pub(crate) object: ObjectKind,

    pub(crate) resource: Resource,

    // Finds one by ID or name, with its ID, project, and name. An ID finds a
    // record in any state, so that a client can follow a removal to its end
    // and retry a request that removed it; a name finds only a live record.
    pub(crate) find: &'static str,

    // Deletes a batch of grants on records that are gone; a record created
    // later under the same name is a new object with a new ID.
    prune: &'static str,
}

// One kind of record that keeps a project from being removed.
struct Content {
    one: &'static str,

    many: &'static str,

    // Up to ten live records, by name or, for a record without one, by ID.
    held: &'static str,

    record: Option<Record>,

    purge: fn(&mut ControllerStore, &mut Purge) -> Result<()>,
}

macro_rules! held {
    ($table:literal, $name:literal, $live:literal) => {
        concat!(
            "SELECT ",
            $name,
            " FROM ",
            $table,
            " WHERE project = ?1 AND ",
            $live,
            " ORDER BY 1 LIMIT 10"
        )
    };
}

macro_rules! ids {
    ($table:literal, $id:literal, $live:literal) => {
        concat!(
            "SELECT ",
            $id,
            " FROM ",
            $table,
            " WHERE project = ?1 AND ",
            $live
        )
    };
}

macro_rules! record {
    ($object:ident, $resource:ident, $table:literal, $live:literal) => {
        record!($object, $resource, $table, "id", "name", $live)
    };
    ($object:ident, $resource:ident, $table:literal, $id:literal, $name:literal, $live:literal) => {
        Record {
            object: ObjectKind::$object,
            resource: Resource::$resource,
            find: concat!(
                "SELECT ",
                $id,
                ", project, ",
                $name,
                " FROM ",
                $table,
                " WHERE (",
                $id,
                " = ?1 OR (",
                $name,
                " = ?1 AND ",
                $live,
                ")) AND (",
                in_scope!("?2"),
                ")"
            ),
            prune: concat!(
                "DELETE FROM relationships WHERE rowid IN (
                    SELECT r.rowid FROM relationships r
                    WHERE r.object_kind = ?1 AND NOT EXISTS (
                        SELECT 1 FROM ",
                $table,
                " WHERE ",
                $id,
                " = r.object_id AND ",
                $live,
                ") LIMIT ?2)"
            ),
        }
    };
}

// What a project holds, in an order that lets the checks of each removal in a
// purge pass.
const CONTENTS: &[Content] = &[
    // A project being purged purges the projects below it by themselves.
    Content {
        one: "project",
        many: "projects",
        held: "SELECT name FROM projects WHERE parent = ?1 ORDER BY 1 LIMIT 10",
        record: None,
        purge: |_, _| Ok(()),
    },
    // One whose sandbox is done adds its image in a moment, which goes too.
    Content {
        one: "image build",
        many: "image builds",
        held: held!(
            "image_builds",
            "json_extract(record, '$.request.name')",
            "state IN ('waiting', 'running', 'storing')"
        ),
        record: None,
        purge: |store, purge| {
            purge.each(
                store,
                ids!("image_builds", "id", "state IN ('waiting', 'running')"),
                |store, id: RequestId, _| store.cancel_image_build(id),
            )
        },
    },
    // A run keeps its name only while it is pending.
    Content {
        one: "run",
        many: "runs",
        held: held!("run_intents", "name", "name IS NOT NULL"),
        record: None,
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!("run_intents", "request", "name IS NOT NULL"),
                |store, run: RequestId, _| store.cancel_run(run, now),
            )
        },
    },
    Content {
        one: "durable sandbox",
        many: "durable sandboxes",
        held: held!("durables", "key", "key IS NOT NULL"),
        record: None,
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!("durables", "id", "state <> 'removed'"),
                |store, id: DurableId, _| store.remove_durable_by_id(id, now),
            )
        },
    },
    // A class goes once its sandboxes are gone.
    Content {
        one: "durable class",
        many: "durable classes",
        held: held!("durable_classes", "name", "name IS NOT NULL"),
        record: Some(record!(
            Durable,
            DurableClass,
            "durable_classes",
            "state <> 'removed'"
        )),
        purge: |store, purge| {
            purge.each(
                store,
                ids!(
                    "durable_classes c",
                    "id",
                    "state <> 'removed' AND NOT EXISTS (
                    SELECT 1 FROM durables d WHERE d.class = c.id AND d.state <> 'removed')"
                ),
                |store, id: DurableClassId, _| store.remove_durable_class(id),
            )
        },
    },
    // A kind's script lets its objects go before the kind and the script go,
    // so objects come first.
    Content {
        one: "object",
        many: "objects",
        held: held!(
            "custom_objects",
            "json_extract(record, '$.kind_name') || '/' || name",
            "TRUE"
        ),
        record: Some(record!(
            Object,
            CustomObject,
            "custom_objects",
            "kind || '/' || id",
            "name",
            "TRUE"
        )),
        purge: |store, purge| {
            let removed = store.remove_project_objects(purge.project, purge.now);
            purge.note(None, removed);
            Ok(())
        },
    },
    Content {
        one: "kind",
        many: "kinds",
        held: held!("kinds", "name", "TRUE"),
        record: Some(record!(Kind, Kind, "kinds", "TRUE")),
        purge: |store, purge| {
            purge.each(
                store,
                ids!("kinds", "id", "TRUE"),
                |store, id: KindId, _| store.remove_kind(id),
            )
        },
    },
    Content {
        one: "script",
        many: "scripts",
        held: held!("scripts", "name", "name IS NOT NULL"),
        record: Some(record!(Script, Script, "scripts", "state <> 'removed'")),
        purge: |store, purge| {
            purge.each(
                store,
                ids!("scripts", "id", "state <> 'removed'"),
                |store, id: ScriptId, _| store.remove_script(id),
            )
        },
    },
    Content {
        one: "workload",
        many: "workloads",
        held: held!("workloads", "COALESCE(name, id)", "state <> 'removed'"),
        record: Some(record!(Workload, Workload, "workloads", "name IS NOT NULL")),
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!("workloads", "id", "state = 'active'"),
                |store, id: WorkloadId, request| store.remove_workload(id, request, false, now),
            )
        },
    },
    Content {
        one: "job group",
        many: "job groups",
        held: held!("job_groups", "name", "name IS NOT NULL"),
        record: Some(record!(
            JobGroup,
            JobGroup,
            "job_groups",
            "name IS NOT NULL"
        )),
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!(
                    "job_groups",
                    "id",
                    "name IS NOT NULL AND json_extract(record, '$.state') <> 'removing'"
                ),
                |store, id: JobGroupId, request| store.remove_job_group(id, request, now),
            )
        },
    },
    Content {
        one: "pool",
        many: "pools",
        held: held!("sandbox_pools", "name", "name IS NOT NULL"),
        record: Some(record!(Pool, Pool, "sandbox_pools", "name IS NOT NULL")),
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!(
                    "sandbox_pools",
                    "id",
                    "name IS NOT NULL AND json_extract(record, '$.state') <> 'removing'"
                ),
                |store, id: PoolId, request_id| {
                    let change = ChangeRequest {
                        request_id,
                        change: Change::Remove { force: true },
                    };
                    store.change_pool(id, &change, now)
                },
            )
        },
    },
    Content {
        one: "function",
        many: "functions",
        held: held!("functions", "name", "name IS NOT NULL"),
        record: Some(record!(Function, Function, "functions", "name IS NOT NULL")),
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!(
                    "functions",
                    "id",
                    "name IS NOT NULL AND json_extract(record, '$.state') <> 'removing'"
                ),
                |store, id: FunctionId, _| store.remove_function(id, now),
            )
        },
    },
    // A checkpoint keeps its instance from being removed.
    Content {
        one: "checkpoint",
        many: "checkpoints",
        held: held!("checkpoints", "COALESCE(name, id)", "state <> 'deleted'"),
        record: Some(record!(
            Checkpoint,
            Checkpoint,
            "checkpoints",
            "state <> 'deleted'"
        )),
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!("checkpoints", "id", "state NOT IN ('deleting', 'deleted')"),
                |store, id: CheckpointId, request| store.remove_checkpoint(id, request, now),
            )
        },
    },
    Content {
        one: "instance",
        many: "instances",
        held: held!("instances", "COALESCE(name, id)", "state <> 'removed'"),
        record: Some(record!(
            Instance,
            Instance,
            "instances",
            "state <> 'removed'"
        )),
        purge: purge_instances,
    },
    Content {
        one: "workspace",
        many: "workspaces",
        held: held!("workspaces", "COALESCE(name, id)", "state <> 'removed'"),
        record: Some(record!(
            Workspace,
            Workspace,
            "workspaces",
            "state <> 'removed'"
        )),
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!("workspaces", "id", "state NOT IN ('deleting', 'removed')"),
                |store, id: WorkspaceId, request| store.remove_workspace(id, request, now),
            )
        },
    },
    Content {
        one: "volume backup",
        many: "volume backups",
        held: held!("volume_backups", "COALESCE(name, id)", "TRUE"),
        record: Some(record!(Backup, Backup, "volume_backups", "TRUE")),
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!("volume_backups", "id", "TRUE"),
                |store, id: BackupId, request| store.remove_backup(id, request, now),
            )
        },
    },
    Content {
        one: "volume",
        many: "volumes",
        held: held!("volumes", "COALESCE(name, id)", "state <> 'removed'"),
        record: Some(record!(Volume, Volume, "volumes", "state <> 'removed'")),
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!("volumes", "id", "state NOT IN ('deleting', 'removed')"),
                |store, id: VolumeId, request| store.remove_volume(id, request, now),
            )
        },
    },
    Content {
        one: "dataset",
        many: "datasets",
        held: held!("datasets", "name", "TRUE"),
        record: Some(record!(Dataset, Dataset, "datasets", "TRUE")),
        purge: |store, purge| {
            purge.each(
                store,
                ids!("datasets", "id", "TRUE"),
                |store, id: DatasetId, _| store.remove_dataset(id, None),
            )
        },
    },
    Content {
        one: "ledger",
        many: "ledgers",
        held: held!("ledgers", "name", "name IS NOT NULL"),
        record: Some(record!(Ledger, Ledger, "ledgers", "name IS NOT NULL")),
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!("ledgers", "id", "name IS NOT NULL"),
                |store, id: LedgerId, request| store.remove_ledger(id, request, now),
            )
        },
    },
    Content {
        one: "bucket",
        many: "buckets",
        held: held!("buckets", "name", "TRUE"),
        record: Some(record!(Bucket, Bucket, "buckets", "TRUE")),
        purge: |store, purge| {
            purge.each(
                store,
                ids!("buckets", "id", "TRUE"),
                |store, id: BucketId, _| store.remove_bucket(id),
            )
        },
    },
    Content {
        one: "private network",
        many: "private networks",
        held: held!("private_networks", "name", "name IS NOT NULL"),
        record: Some(record!(
            Network,
            PrivateNetwork,
            "private_networks",
            "name IS NOT NULL"
        )),
        purge: |store, purge| {
            purge.each(
                store,
                ids!("private_networks", "id", "name IS NOT NULL"),
                |store, id: NetworkId, _| store.remove_private_network(id),
            )
        },
    },
    Content {
        one: "egress policy",
        many: "egress policies",
        held: held!("egress_catalog", "name", "name IS NOT NULL"),
        record: Some(record!(
            Egress,
            EgressPolicy,
            "egress_catalog",
            "name IS NOT NULL"
        )),
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!(
                    "egress_catalog",
                    "id || ':' || revision",
                    "name IS NOT NULL"
                ),
                |store, reference: String, request| {
                    let reference = reference.parse::<PolicyReference>().map_err(|error| {
                        StoreError::corrupt("a stored egress policy does not parse")
                            .with_source(error)
                    })?;
                    store.remove_egress(request, reference, now)
                },
            )
        },
    },
    Content {
        one: "route",
        many: "routes",
        held: held!("edge_routes", "name", "TRUE"),
        record: Some(record!(Route, Route, "edge_routes", "TRUE")),
        purge: |store, purge| {
            let now = purge.now;
            purge.each(
                store,
                ids!("edge_routes", "id", "TRUE"),
                |store, id: RouteId, _| store.remove_route(id, now),
            )
        },
    },
    // An issuer holds its admin secret until its users are revoked.
    Content {
        one: "issuer",
        many: "issuers",
        held: held!("issuers", "name", "TRUE"),
        record: None,
        purge: |store, purge| {
            purge.each(
                store,
                ids!("issuers", "id", "TRUE"),
                |store, id: IssuerId, _| store.remove_issuer(id),
            )
        },
    },
    Content {
        one: "secret",
        many: "secrets",
        held: held!("managed_secrets", "name", "TRUE"),
        record: Some(record!(Secret, Secret, "managed_secrets", "TRUE")),
        purge: |store, purge| {
            store.delete_secret_settings(purge.project)?;
            purge.each(
                store,
                ids!("managed_secrets", "name", "TRUE"),
                |store, name: String, _| store.remove_secret(&name),
            )
        },
    },
    Content {
        one: "KMS key",
        many: "KMS keys",
        held: held!("kms_keys", "name", "TRUE"),
        record: Some(record!(Kms, KmsKey, "kms_keys", "TRUE")),
        purge: |store, purge| {
            purge.each(
                store,
                ids!("kms_keys", "id", "TRUE"),
                |store, id: KmsKeyId, _| store.remove_kms_key(id),
            )
        },
    },
    Content {
        one: "certificate authority",
        many: "certificate authorities",
        held: held!("authorities", "name", "TRUE"),
        record: Some(record!(Ca, Authority, "authorities", "TRUE")),
        purge: |store, purge| {
            purge.each(
                store,
                ids!("authorities", "id", "TRUE"),
                |store, id: AuthorityId, _| store.remove_ca(id),
            )
        },
    },
];

// Records that routes name and that go with their project.
const SETTINGS: &[Record] = &[
    record!(Fault, Fault, "faults", "id", "id", "TRUE"),
    record!(Oidc, OidcProvider, "oidc_providers", "TRUE"),
    record!(Hook, Hook, "admission_hooks", "TRUE"),
    record!(ApiKey, ApiKey, "api_keys", "TRUE"),
    record!(Image, Image, "image_names", "TRUE"),
];

// Settings that name secrets, which would keep a purge from removing them.
const SECRET_SETTINGS: [&str; 2] = [
    "DELETE FROM log_sinks WHERE project = ?1",
    "DELETE FROM registry_logins WHERE project = ?1",
];

// What a project keeps that is not a record of its own, deleted with it.
const LEFTOVERS: [&str; 22] = [
    "DELETE FROM api_keys WHERE project = ?1",
    "DELETE FROM route_passes WHERE project = ?1",
    "DELETE FROM screen_links WHERE project = ?1",
    "DELETE FROM counters WHERE project = ?1",
    "DELETE FROM prices WHERE project = ?1",
    "DELETE FROM budget_marks WHERE project = ?1",
    "DELETE FROM admission_hooks WHERE project = ?1",
    "DELETE FROM credentials WHERE project = ?1",
    "DELETE FROM function_call_steps
        WHERE call IN (SELECT id FROM function_calls WHERE project = ?1)",
    "DELETE FROM function_call_messages
        WHERE call IN (SELECT id FROM function_calls WHERE project = ?1)",
    "DELETE FROM function_calls WHERE project = ?1",
    "DELETE FROM bundles WHERE project = ?1",
    "DELETE FROM image_versions
        WHERE line IN (SELECT id FROM image_names WHERE project = ?1)",
    "DELETE FROM image_names WHERE project = ?1",
    "DELETE FROM image_steps WHERE project = ?1",
    "DELETE FROM checkpoint_keys WHERE project = ?1",
    "DELETE FROM checkpoint_volume_keys
        WHERE checkpoint IN (SELECT id FROM checkpoints WHERE project = ?1)",
    "DELETE FROM volume_keys WHERE project = ?1",
    "DELETE FROM ledger_keys WHERE project = ?1",
    "DELETE FROM project_keys WHERE project = ?1",
    "DELETE FROM owned WHERE project = ?1",
    "DELETE FROM faults WHERE project = ?1",
];

const LIST_PROJECT_INSTANCES: &str =
    "SELECT record FROM instances WHERE project = ?1 AND state <> 'removed'";

fn grantable() -> impl Iterator<Item = &'static Record> {
    CONTENTS
        .iter()
        .filter_map(|content| content.record.as_ref())
        .chain(SETTINGS)
}

pub(crate) fn record_of(object: ObjectKind) -> Option<&'static Record> {
    grantable().find(|record| record.object == object)
}

// Deletes up to `batch` grants on the gone records of each kind.
pub(crate) fn prune_grants(connection: &Connection, batch: u32) -> Result<()> {
    for record in grantable() {
        records::execute(
            connection,
            record.prune,
            params![record.object.as_str(), batch],
        )?;
    }
    Ok(())
}

// What keeps the project from being removed.
pub(crate) fn remaining(connection: &Connection, project: ProjectId) -> Result<Vec<Dependents>> {
    let mut found = Vec::new();
    for content in CONTENTS {
        let names: Vec<String> = records::values(connection, content.held, [project])?;
        if !names.is_empty() {
            found.push(Dependents {
                kind: content.many.to_owned(),
                names,
            });
        }
    }
    Ok(found)
}

pub(crate) fn delete_leftovers(connection: &Connection, project: ProjectId) -> Result<()> {
    for sql in SECRET_SETTINGS.iter().chain(&LEFTOVERS) {
        records::execute(connection, sql, [project])?;
    }
    Ok(())
}

// One pass of a purge.
pub(crate) struct Purge {
    project: ProjectId,

    // The request that asked for the purge, which the requests of its steps
    // derive from.
    request: RequestId,

    now: UnixMillis,

    kind: &'static str,

    refused: Option<String>,
}

impl Purge {
    fn request(&self, id: &str, action: &str) -> RequestId {
        RequestId::derived(self.request, &format!("{}/{id}/{action}", self.kind))
    }

    // Keeps the first refusal of the pass, which the project shows until a
    // pass ends without one.
    fn note<T>(&mut self, which: Option<&str>, removed: Result<T>) {
        let Err(error) = removed else {
            return;
        };
        if error.is_not_found() || self.refused.is_some() {
            return;
        }

        let which = which.map_or_default(|which| format!(" {which}"));
        self.refused = Some(format!("{}{which}: {}", self.kind, error.report()));
    }

    // Asks for the removal of each record that `query` lists.
    fn each<T: FromSql + ToString, R>(
        &mut self,
        store: &mut ControllerStore,
        query: &str,
        remove: impl Fn(&mut ControllerStore, T, RequestId) -> Result<R>,
    ) -> Result<()> {
        for id in records::values::<T>(&store.connection, query, [self.project])? {
            let shown = id.to_string();
            let request = self.request(&shown, "remove");
            let removed = remove(store, id, request);
            self.note(Some(&shown), removed);
        }
        Ok(())
    }
}

// Asks for the removal of everything the project holds, and returns the first
// refusal.
pub(crate) fn purge(
    store: &mut ControllerStore,
    project: ProjectId,
    request: RequestId,
    now: UnixMillis,
) -> Result<Option<String>> {
    let mut purge = Purge {
        project,
        request,
        now,
        kind: "",
        refused: None,
    };
    for content in CONTENTS {
        purge.kind = content.one;
        (content.purge)(store, &mut purge)?;
    }
    Ok(purge.refused)
}

// An instance stops before it is removed.
fn purge_instances(store: &mut ControllerStore, purge: &mut Purge) -> Result<()> {
    let instances: Vec<Instance> =
        records::list(&store.connection, LIST_PROJECT_INSTANCES, [purge.project])?;
    for instance in instances {
        if instance.desired == DesiredState::Absent {
            continue;
        }

        let stopped = instance.desired == DesiredState::Stopped || instance.observed.ended();
        let (action, label) = if stopped {
            (OperationKind::Remove, "remove")
        } else {
            (OperationKind::Stop, "stop")
        };
        let request = purge.request(&instance.id.to_string(), label);
        let removed = store.service_request(instance.id, request, action, purge.now);
        purge.note(Some(instance.spec.name.as_str()), removed);
    }
    Ok(())
}

impl ControllerStore {
    fn delete_secret_settings(&mut self, project: ProjectId) -> Result<()> {
        let tx = self.connection.write()?;
        for sql in SECRET_SETTINGS {
            records::execute(&tx, sql, [project])?;
        }
        tx.commit()
    }
}
