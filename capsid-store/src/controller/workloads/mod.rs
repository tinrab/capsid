mod actions;
mod admission;
pub(crate) mod budget;
mod changes;
pub(crate) mod claims;
mod deploy;
mod handover;
pub(crate) mod moves;
mod plan;
mod progress;
mod removal;
mod rollout;
pub(crate) mod scaling;
pub(crate) mod system;

use std::collections::BTreeMap;

use capsid_core::len_u64;
use capsid_database::{
    Resource, Result, StoreError,
    records::{self, Page},
    target::Target,
};
use capsid_model::{
    DesiredState, Instance, InstanceId, JobRunId, Name, Operation, OperationKind, ReplicaId,
    RequestId, RevisionId, WorkloadId,
    autoscale::{Action, queue},
    restart::Origin,
    time::UnixMillis,
    workload::{AcquisitionState, DesiredSelection, Lifecycle, Revision, Spec, State, Workload},
};
use capsid_placement::reservation::PUBLISHER_MEMORY_MIB;
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, events,
        instances::{
            cancel_intent, find_operation, get_created, get_operation_for_request,
            request_in_transaction,
        },
        job_groups, workload_sources,
    },
    named,
    receipts::{self, RequestKind},
    scope::in_scope,
};

pub use self::actions::ActionRun;
pub(crate) use self::{
    deploy::{Owner, deploy},
    removal::begin_removal,
    rollout::{restart_for_secret, retire_selected, scale_in_transaction},
};

const WORKLOAD_BY_INSTANCE: &str = "
    SELECT w.record FROM workload_records w
    JOIN workload_launches l ON l.workload = w.id
    JOIN instances i ON i.creation_request = l.request
    WHERE i.id = ?1";

const WORKLOAD_BY_LAUNCH: &str = "
    SELECT w.record FROM workload_records w
    JOIN workload_launches l ON l.workload = w.id
    WHERE l.request = ?1";

const LIST_PUBLISHED_REVISIONS: &str = "
    SELECT r.record FROM workloads w
    JOIN workload_revisions r ON r.id = w.revision
    WHERE w.name IS NOT NULL
        AND w.job IS NULL
        AND json_array_length(json_extract(r.record, '$.spec.published_ports')) > 0";

const INSERT_WORKLOAD: &str = "
    INSERT INTO workloads (id, project, name, state, revision, job, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";

const UPDATE_WORKLOAD: &str = "
    UPDATE workloads SET name = ?2, state = ?3, revision = ?4, job = ?5, record = ?6
    WHERE id = ?1";

const LIST_REPLICAS: &str =
    "SELECT id, position, record FROM workload_replicas WHERE workload = ?1";

const PUT_REPLICA: &str = "
    INSERT INTO workload_replicas (id, workload, position, record) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET position = excluded.position, record = excluded.record";

const DELETE_REPLICA: &str = "DELETE FROM workload_replicas WHERE id = ?1";

const LIST_INSTANCES: &str = "
    SELECT i.record FROM workload_launches l
    JOIN instances i ON i.creation_request = l.request
    WHERE l.workload = ?1 AND i.state <> 'removed'
    ORDER BY i.id";

const LIST_IMAGES: &str = "
    SELECT DISTINCT json_extract(i.record, '$.spec.image') FROM instances i
    JOIN workload_launches l ON l.request = i.creation_request
    JOIN workloads w ON w.id = l.workload
    WHERE w.name IS NOT NULL";

const REVISION_BY_ID: &str = "SELECT record FROM workload_revisions WHERE id = ?1";

const LIST_REVISIONS: &str =
    "SELECT record FROM workload_revisions WHERE workload = ?1 ORDER BY number";

const LAUNCH_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM workload_launches WHERE request = ?1)";

const PAGE_WORKLOADS: &str = concat!(
    "
    SELECT id, record FROM workload_records
    WHERE name IS NOT NULL
        AND (?2 IS NULL OR id > ?2)
        AND (",
    in_scope!("?1"),
    ")
    ORDER BY id"
);

const LIST_WORKLOADS: &str = concat!(
    "
    SELECT record FROM workload_records
    WHERE name IS NOT NULL
        AND (",
    in_scope!("?1"),
    ")
    ORDER BY rowid"
);

named::named!(Workload {
    id: WorkloadId,
    resource: Workload,
    table: "workload_records"
});

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Request {
    Queue {
        target: String,
        workload: WorkloadId,
        operation: Box<queue::Operation>,
        result: Box<queue::State>,
    },
    Deploy {
        spec: Box<Spec>,
        workload: WorkloadId,
        selection: DesiredSelection,
        job: Option<JobRunId>,
    },
    Rollback {
        target: String,
        workload: WorkloadId,
        revision: RevisionId,
        selection: DesiredSelection,
    },
    Autoscale {
        target: String,
        workload: WorkloadId,
        action: Action,
    },
    AutomaticScale {
        workload: WorkloadId,
        selection: DesiredSelection,
    },
    Scale {
        target: String,
        workload: WorkloadId,
        replicas: u16,
        selection: DesiredSelection,
    },
    Remove {
        target: String,
        workload: WorkloadId,
    },
    Promote {
        target: String,
        workload: WorkloadId,
    },
    Action {
        target: String,
        workload: WorkloadId,
        action: Name,
        ordinal: Option<u16>,
        replica: u16,
        instance: InstanceId,
    },
    RetryJob {
        target: String,
        workload: WorkloadId,
        job: JobRunId,
        allow_unknown: bool,
    },
}

pub(crate) fn find(connection: &Connection, id: WorkloadId) -> Result<Workload> {
    named::find_id::<Workload>(connection, &id)
}

pub(crate) fn find_revision(connection: &Connection, id: RevisionId) -> Result<Revision> {
    records::find(connection, REVISION_BY_ID, [id], Resource::Revision, id)
}

// The replicas have rows of their own, which `workload_records` puts back, so a
// change to one of them writes only that one.
fn encode_without_replicas(workload: &Workload) -> Result<String> {
    let mut record = serde_json::to_value(workload)?;
    if let Some(fields) = record.as_object_mut() {
        fields.remove("replicas");
    }
    records::encode(&record)
}

fn write_replicas(connection: &Connection, workload: &Workload) -> Result<()> {
    let stored = records::rows(connection, LIST_REPLICAS, [workload.id], |row| {
        Ok((
            row.get::<_, ReplicaId>(0)?,
            (row.get::<_, i64>(1)?, row.get::<_, String>(2)?),
        ))
    })?;
    let mut stored: BTreeMap<_, _> = stored.into_iter().collect();
    let mut last = -1;
    for replica in &workload.replicas {
        let record = records::encode(replica)?;
        let old = stored.remove(&replica.id);
        // Replicas keep their positions, unless they changed places.
        let position = match &old {
            Some((position, _)) if *position > last => *position,
            _ => last + 1,
        };
        last = position;
        if old.as_ref() != Some(&(position, record.clone())) {
            records::execute(
                connection,
                PUT_REPLICA,
                params![replica.id, workload.id, position, record],
            )?;
        }
    }

    for id in stored.keys() {
        records::execute(connection, DELETE_REPLICA, [id])?;
    }
    Ok(())
}

fn insert_workload(connection: &Connection, workload: &Workload, now: UnixMillis) -> Result<()> {
    records::execute(
        connection,
        INSERT_WORKLOAD,
        params![
            workload.id,
            workload.project,
            workload.name,
            workload.state.as_str(),
            workload.revision,
            workload.job,
            encode_without_replicas(workload)?,
        ],
    )?;
    write_replicas(connection, workload)?;
    events::record(connection, None, workload, now)
}

pub(crate) fn update_workload(
    connection: &Connection,
    workload: &Workload,
    now: UnixMillis,
) -> Result<()> {
    let before: Option<Workload> = named::get_id(connection, &workload.id)?;
    if before.as_ref() == Some(workload) {
        return Ok(());
    }

    records::update(
        connection,
        UPDATE_WORKLOAD,
        params![
            workload.id,
            (workload.state != Lifecycle::Removed).then_some(&workload.name),
            workload.state.as_str(),
            workload.revision,
            workload.job,
            encode_without_replicas(workload)?,
        ],
        Resource::Workload,
        workload.id,
    )?;
    write_replicas(connection, workload)?;
    events::record(connection, before.as_ref(), workload, now)
}

// Whether the replica `instance` may sleep: it is the one its service wants,
// on the current template, with nothing under way that replaces it.
pub(crate) fn check_settled(workload: &Workload, instance: &Instance) -> Result<()> {
    if workload.job.is_some() || workload.system || workload.desired_replicas > 1 {
        return Err(StoreError::conflict(
            "only the replica of a service with one replica can sleep",
        ));
    }

    let settled = workload.state == Lifecycle::Active
        && workload.replicas.iter().any(|replica| {
            replica.state
                == State::Bound {
                    instance: instance.id,
                }
                && replica.generation == workload.template_generation
                && replica.active_rollout().is_none()
        });
    if !settled {
        return Err(StoreError::busy(format!(
            "service {} is replacing this replica; it can sleep once that is done",
            workload.name
        )));
    }
    Ok(())
}

// The workload that `instance` is a replica of.
pub(crate) fn get_owner(connection: &Connection, instance: InstanceId) -> Result<Option<Workload>> {
    records::get(connection, WORKLOAD_BY_INSTANCE, [instance])
}

// The workload that a request launches a replica of.
pub(crate) fn get_launched(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<Workload>> {
    records::get(connection, WORKLOAD_BY_LAUNCH, [request])
}

pub(crate) fn publisher(connection: &Connection, request: RequestId) -> Result<Option<WorkloadId>> {
    Ok(get_launched(connection, request)?
        .and_then(|workload| workload.managed_publications().then_some(workload.id)))
}

pub(crate) fn launch_allowed(connection: &Connection, request: RequestId) -> Result<bool> {
    let Some(workload) = get_launched(connection, request)? else {
        return Ok(true);
    };
    Ok(workload.state == Lifecycle::Active
        && job_groups::admitted(connection, workload.id)?
        && workload.replicas.iter().any(|replica| {
            replica.run_request == request && replica.state == State::Pending
                || matches!(replica.state, State::Bound { .. })
                    && replica
                        .active_rollout()
                        .is_some_and(|rollout| rollout.selection.run_request == request)
        }))
}

pub(crate) fn manual_stop(connection: &Connection, instance: &Instance) -> Result<bool> {
    let operation = find_operation(connection, instance.operation)?;
    Ok(operation.source.is_operator()
        && matches!(
            operation.action,
            OperationKind::Stop | OperationKind::Remove
        ))
}

fn cleanup_request(
    connection: &Connection,
    instance: InstanceId,
    request: RequestId,
    action: OperationKind,
    now: UnixMillis,
) -> Result<Operation> {
    let old = get_operation_for_request(connection, request)?;
    let operator = old.is_some_and(|operation| operation.source.is_operator());
    request_in_transaction(
        connection,
        None,
        instance,
        request,
        action,
        if operator {
            Origin::Operator
        } else {
            Origin::Rollout
        },
        now,
    )
}

// Stops the instance that `request` made, if it made one, and otherwise cancels
// its run.
fn stop_launch(
    connection: &Connection,
    request: RequestId,
    stop: RequestId,
    now: UnixMillis,
) -> Result<()> {
    if let Some(instance) = get_created(connection, request)?
        && instance.desired != DesiredState::Absent
    {
        cleanup_request(connection, instance.id, stop, OperationKind::Stop, now)?;
    }
    cancel_intent(connection, request, now)
}

impl ControllerStore {
    pub fn manually_stopped(&self, instance: &Instance) -> Result<bool> {
        manual_stop(&self.connection, instance)
    }

    pub fn service_request(
        &mut self,
        instance: InstanceId,
        request: RequestId,
        action: OperationKind,
        now: UnixMillis,
    ) -> Result<Operation> {
        let tx = self.connection.write()?;
        let operation = cleanup_request(&tx, instance, request, action, now)?;
        tx.commit()?;
        Ok(operation)
    }

    pub fn replica_workload(&self, instance: InstanceId) -> Result<Option<Workload>> {
        get_owner(&self.connection, instance)
    }

    pub fn publication_memory_mib(&self) -> Result<u64> {
        let revisions: Vec<Revision> =
            records::list(&self.connection, LIST_PUBLISHED_REVISIONS, [])?;
        Ok(len_u64(revisions.len()).saturating_mul(PUBLISHER_MEMORY_MIB))
    }

    pub fn get_workload_selection(&self, id: RequestId) -> Result<Option<DesiredSelection>> {
        Ok(
            match receipts::get::<Request>(&self.connection, self.scope, RequestKind::Workload, id)?
            {
                Some(
                    Request::Deploy { selection, .. }
                    | Request::Rollback { selection, .. }
                    | Request::Scale { selection, .. }
                    | Request::AutomaticScale { selection, .. },
                ) => Some(selection),
                _ => None,
            },
        )
    }

    pub fn list_workload_revisions(
        &self,
        target: impl Into<Target<WorkloadId>>,
    ) -> Result<Vec<Revision>> {
        let tx = self.connection.snapshot()?;
        let workload = named::find_named::<Workload>(&tx, self.scope, target)?;
        records::list(&tx, LIST_REVISIONS, [workload.id])
    }

    pub fn list_workload_instances(&self, id: WorkloadId) -> Result<Vec<Instance>> {
        records::list(&self.connection, LIST_INSTANCES, [id])
    }

    pub fn list_workload_images(&self) -> Result<Vec<ContentDigest>> {
        let tx = self.connection.snapshot()?;
        let mut images: Vec<ContentDigest> = records::values(&tx, LIST_IMAGES, [])?;
        for source in workload_sources::list_live(&tx)? {
            if let AcquisitionState::Ready { resolved, .. } = source.state {
                images.push(resolved.image);
            }
        }
        Ok(images)
    }

    pub fn is_workload_launch(&self, id: RequestId) -> Result<bool> {
        records::exists(&self.connection, LAUNCH_EXISTS, [id])
    }

    pub fn find_workload(&self, target: impl Into<Target<WorkloadId>>) -> Result<Workload> {
        named::find_named::<Workload>(&self.connection, self.scope, target)
    }

    pub fn get_workload(&self, target: impl Into<Target<WorkloadId>>) -> Result<Option<Workload>> {
        named::get_named::<Workload>(&self.connection, self.scope, &target.into())
    }

    pub fn find_workload_revision(&self, id: RevisionId) -> Result<Revision> {
        find_revision(&self.connection, id)
    }

    pub fn page_workloads(&self, after: Option<&str>) -> Result<Page<Workload>> {
        records::page(
            &self.connection,
            PAGE_WORKLOADS,
            params![self.scope.glob(), after],
        )
    }

    pub(crate) fn list_workloads(&self) -> Result<Vec<Workload>> {
        records::list(&self.connection, LIST_WORKLOADS, [self.scope.glob()])
    }
}

#[cfg(test)]
mod tests;
