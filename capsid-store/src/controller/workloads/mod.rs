mod actions;
mod admission;
pub(crate) mod budget;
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
    Instance, InstanceId, JobRunId, Operation, OperationKind, ReplicaId, RequestId, RevisionId,
    VolumeId, WorkloadId,
    autoscale::{Action, queue},
    restart::Origin,
    time::UnixMillis,
    workload::{AcquisitionState, DesiredSelection, Lifecycle, Revision, Spec, State, Workload},
};
use capsid_placement::reservation::PUBLISHER_MEMORY_MIB;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, events,
        instances::{find_operation, get_operation_for_request, request_in_transaction},
        job_groups,
    },
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::in_scope,
};

pub use self::actions::ActionRun;
pub(crate) use self::{
    deploy::{Owner, deploy, existing},
    removal::begin_removal,
    rollout::{restart_for_secret, retire_selected, scale_in_transaction},
};

const OWNER: &str = "
    SELECT w.record FROM workload_records w
    JOIN workload_launches l ON l.workload = w.id
    JOIN instances i ON i.creation_request = l.request
    WHERE i.id = ?1";

const LAUNCH_OWNER: &str = "
    SELECT w.record FROM workload_records w
    JOIN workload_launches l ON l.workload = w.id
    WHERE l.request = ?1";

const CREATED: &str = "SELECT record FROM instances WHERE creation_request = ?1";

const PUBLISHED_REVISIONS: &str = "
    SELECT r.record FROM workloads w
    JOIN workload_revisions r ON r.id = w.revision
    WHERE w.name IS NOT NULL
        AND w.job IS NULL
        AND json_array_length(json_extract(r.record, '$.spec.published_ports')) > 0";

const INSERT_WORKLOAD: &str = "
    INSERT INTO workloads (id, name, state, revision, job, record, project)
    VALUES (?1, ?2, json_extract(?5, '$.state.kind'), ?3, ?4, ?5, json_extract(?5, '$.project'))";

const UPDATE_WORKLOAD: &str = "
    UPDATE workloads SET name = ?2, state = json_extract(?5, '$.state.kind'), revision = ?3,
        job = ?4, record = ?5
    WHERE id = ?1";

const REPLICAS: &str = "SELECT id, position, record FROM workload_replicas WHERE workload = ?1";

const PUT_REPLICA: &str = "
    INSERT INTO workload_replicas (id, workload, position, record) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET position = excluded.position, record = excluded.record";

const DELETE_REPLICA: &str = "DELETE FROM workload_replicas WHERE id = ?1";

const INSTANCES: &str = "
    SELECT i.record FROM workload_launches l
    JOIN instances i ON i.creation_request = l.request
    WHERE l.workload = ?1 AND i.state <> 'removed'
    ORDER BY i.id";

const IMAGES: &str = "
    SELECT DISTINCT json_extract(i.record, '$.spec.image') FROM instances i
    JOIN workload_launches l ON l.request = i.creation_request
    JOIN workloads w ON w.id = l.workload
    WHERE w.name IS NOT NULL";

const WORKLOAD_REVISION_BY_ID: &str = "SELECT record FROM workload_revisions WHERE id = ?1";

const WORKLOAD_REVISIONS_BY_WORKLOAD: &str =
    "SELECT record FROM workload_revisions WHERE workload = ?1 ORDER BY number";

const WORKLOAD_LAUNCH_EXISTS_BY_REQUEST: &str =
    "SELECT EXISTS(SELECT 1 FROM workload_launches WHERE request = ?1)";

const PAGE: &str = concat!(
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
    "SELECT record FROM workload_records
            WHERE name IS NOT NULL
                AND (",
    in_scope!("?1"),
    ")
            ORDER BY rowid"
);

impl Named for Workload {
    type Id = WorkloadId;

    const RESOURCE: Resource = Resource::Workload;

    const BY_ID: &'static str = concat!(
        "
        SELECT record FROM workload_records
        WHERE id = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );

    const BY_NAME: &'static str = concat!(
        "
        SELECT record FROM workload_records
        WHERE name = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );
}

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
        #[serde(default)]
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

pub(crate) fn revision(connection: &Connection, id: RevisionId) -> Result<Revision> {
    records::find(
        connection,
        WORKLOAD_REVISION_BY_ID,
        [id],
        Resource::Revision,
        id,
    )
}

// The replicas have rows of their own, which `workload_records` puts back, so a
// change to one of them writes only that one.
fn write(connection: &Connection, sql: &str, workload: &Workload) -> Result<()> {
    let mut record = serde_json::to_value(workload)?;
    if let Some(fields) = record.as_object_mut() {
        fields.remove("replicas");
    }

    records::execute(
        connection,
        sql,
        params![
            workload.id,
            (workload.state != Lifecycle::Removed).then_some(&workload.name),
            workload.revision,
            workload.job,
            records::encode(&record)?,
        ],
    )?;
    write_replicas(connection, workload)
}

fn write_replicas(connection: &Connection, workload: &Workload) -> Result<()> {
    let stored = records::rows(connection, REPLICAS, [workload.id], |row| {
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

fn insert(connection: &Connection, workload: &Workload, wall: UnixMillis) -> Result<()> {
    write(connection, INSERT_WORKLOAD, workload)?;
    events::record(connection, None, workload, wall)
}

pub(crate) fn update_workload(
    connection: &Connection,
    workload: &Workload,
    wall: UnixMillis,
) -> Result<()> {
    let before: Option<Workload> = named::get_id(connection, &workload.id)?;
    if before.as_ref() == Some(workload) {
        return Ok(());
    }

    write(connection, UPDATE_WORKLOAD, workload)?;
    events::record(connection, before.as_ref(), workload, wall)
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
                && replica
                    .rollout
                    .as_ref()
                    .is_none_or(|rollout| rollout.phase.terminal())
        });
    if !settled {
        return Err(StoreError::busy(format!(
            "service {} is replacing this replica; it can sleep once that is done",
            workload.name
        )));
    }
    Ok(())
}

pub(crate) fn owner(connection: &Connection, instance: InstanceId) -> Result<Option<Workload>> {
    records::get(connection, OWNER, [instance])
}

// The workload that a request launches a replica of.
pub(crate) fn launched(connection: &Connection, request: RequestId) -> Result<Option<Workload>> {
    records::get(connection, LAUNCH_OWNER, [request])
}

pub(crate) fn publisher(connection: &Connection, request: RequestId) -> Result<Option<WorkloadId>> {
    Ok(launched(connection, request)?
        .and_then(|workload| workload.managed_publications().then_some(workload.id)))
}

pub(crate) fn launch_allowed(connection: &Connection, request: RequestId) -> Result<bool> {
    let Some(workload) = records::get::<Workload>(connection, LAUNCH_OWNER, [request])? else {
        return Ok(true);
    };
    Ok(workload.state == Lifecycle::Active
        && job_groups::admitted(connection, workload.id)?
        && workload.replicas.iter().any(|replica| {
            replica.run_request == request && replica.state == State::Pending
                || matches!(replica.state, State::Bound { .. })
                    && replica.rollout.as_ref().is_some_and(|rollout| {
                        rollout.selection.run_request == request && !rollout.phase.terminal()
                    })
        }))
}

pub(crate) fn created(connection: &Connection, request: RequestId) -> Result<Option<Instance>> {
    records::get(connection, CREATED, [request])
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
    tx: &Connection,
    instance: InstanceId,
    request: RequestId,
    action: OperationKind,
) -> Result<Operation> {
    let old = get_operation_for_request(tx, request)?;
    let operator = old.is_some_and(|operation| operation.source.is_operator());
    request_in_transaction(
        tx,
        None,
        instance,
        request,
        action,
        if operator {
            Origin::Operator
        } else {
            Origin::Rollout
        },
    )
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
    ) -> Result<Operation> {
        let tx = self.connection.write()?;
        let operation = cleanup_request(&tx, instance, request, action)?;
        tx.commit()?;
        Ok(operation)
    }

    // The workload that `instance` is a replica of.
    pub fn replica_workload(&self, instance: InstanceId) -> Result<Option<Workload>> {
        owner(&self.connection, instance)
    }

    pub fn publication_memory_mib(&self) -> Result<u64> {
        let revisions: Vec<Revision> = records::list(&self.connection, PUBLISHED_REVISIONS, [])?;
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
        let target = target.into();
        let workload = named::find_named::<Workload>(&self.connection, self.scope, &target)?;
        records::list(
            &self.connection,
            WORKLOAD_REVISIONS_BY_WORKLOAD,
            [workload.id],
        )
    }

    pub fn list_workload_instances(&self, id: WorkloadId) -> Result<Vec<Instance>> {
        records::list(&self.connection, INSTANCES, [id])
    }

    pub fn list_workload_images(&self) -> Result<Vec<capsid_protocol::ContentDigest>> {
        let stored: Vec<String> = records::values(&self.connection, IMAGES, [])?;
        let mut images = stored
            .into_iter()
            .map(|image| image.parse())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| StoreError::corrupt("stored instance image identity is corrupt"))?;
        for source in self.list_revision_sources()? {
            if let AcquisitionState::Ready { resolved, .. } = source.state {
                images.push(resolved.image);
            }
        }
        Ok(images)
    }

    pub fn workload_launch(&self, id: RequestId) -> Result<bool> {
        records::exists(&self.connection, WORKLOAD_LAUNCH_EXISTS_BY_REQUEST, [id])
    }

    pub fn find_workload(&self, target: impl Into<Target<WorkloadId>>) -> Result<Workload> {
        named::find_named::<Workload>(&self.connection, self.scope, target)
    }

    pub fn get_workload(&self, target: impl Into<Target<WorkloadId>>) -> Result<Option<Workload>> {
        named::get_named::<Workload>(&self.connection, self.scope, &target.into())
    }

    pub fn find_workload_revision(&self, id: RevisionId) -> Result<Revision> {
        revision(&self.connection, id)
    }

    pub fn page_workloads(&self, after: Option<&str>) -> Result<Page<Workload>> {
        records::page(&self.connection, PAGE, params![self.scope.glob(), after])
    }

    pub fn list_workloads(&self) -> Result<Vec<Workload>> {
        records::list(&self.connection, LIST_WORKLOADS, [self.scope.glob()])
    }

    pub fn list_volume_workloads(&self, volume: VolumeId) -> Result<Vec<WorkloadId>> {
        self.list_workloads()?
            .into_iter()
            .map(|workload| {
                let revisions = self.list_workload_revisions(workload.id)?;
                Ok(revisions
                    .iter()
                    .any(|revision| revision.mounts.iter().any(|mount| mount.volume == volume))
                    .then_some(workload.id))
            })
            .collect::<Result<Vec<_>>>()
            .map(|items| items.into_iter().flatten().collect())
    }
}

#[cfg(test)]
mod tests;
