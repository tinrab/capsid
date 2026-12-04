mod deploy;
mod events;
pub(crate) mod moves;
mod removal;
mod rollout;
mod scaling;

use capsid_model::{
    Instance, InstanceId, JobRunId, Operation, OperationKind, ProjectId, RequestId, RevisionId,
    VolumeId, WorkloadId,
    autoscale::Action,
    publication::Http,
    restart::Origin,
    workload::{AcquisitionState, DesiredSelection, Lifecycle, Revision, Spec, State, Workload},
};
use capsid_placement::reservation::PUBLISHER_MEMORY_MIB;
pub use deploy::deploy_with_source;
pub use rollout::{retire_selected, scale_in_transaction};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, Resource, StoreError, Target,
        authority::Transaction,
        receipts::{self, RequestKind},
        records,
    },
    named::{self, Named},
};

const OWNER: &str = "
    SELECT w.record FROM workloads w
    JOIN workload_launches l ON l.workload = w.id
    JOIN instances i ON i.creation_request = l.request
    WHERE i.id = ?1";

const LAUNCH_OWNER: &str = "
    SELECT w.record FROM workloads w
    JOIN workload_launches l ON l.workload = w.id
    WHERE l.request = ?1";

const CREATED: &str = "SELECT record FROM instances WHERE creation_request = ?1";

const PUBLISHED_REVISIONS: &str = "
    SELECT r.record FROM workloads w
    JOIN workload_revisions r ON r.id = w.revision
    WHERE w.name IS NOT NULL
        AND w.job IS NULL
        AND json_array_length(json_extract(r.record, '$.spec.published_ports')) > 0";

const INSERT: &str = "
    INSERT INTO workloads (id, name, state, revision, job, record, project)
    VALUES (?1, ?2, json_extract(?5, '$.state.kind'), ?3, ?4, ?5, json_extract(?5, '$.project'))";

const UPDATE: &str = "
    UPDATE workloads SET name = ?2, state = json_extract(?5, '$.state.kind'), revision = ?3,
        job = ?4, record = ?5
    WHERE id = ?1";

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

impl Named for Workload {
    type Id = WorkloadId;

    const RESOURCE: Resource = Resource::Workload;

    const BY_ID: &'static str =
        "SELECT record FROM workloads WHERE id = ?1 AND (?2 IS NULL OR project = ?2)";

    const BY_NAME: &'static str =
        "SELECT record FROM workloads WHERE name = ?1 AND (?2 IS NULL OR project = ?2)";
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Request {
    Queue {
        target: String,
        workload: WorkloadId,
        operation: Box<capsid_model::autoscale::queue::Operation>,
        result: Box<capsid_model::autoscale::queue::State>,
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

pub fn find(
    connection: &Connection,
    scope: Option<ProjectId>,
    target: impl Into<Target<WorkloadId>>,
) -> Result<Workload, StoreError> {
    named::find_named(connection, scope, target)
}

pub fn find_by_id(connection: &Connection, id: WorkloadId) -> Result<Workload, StoreError> {
    named::find_id::<Workload>(connection, &id)
}

pub fn revision(connection: &Connection, id: RevisionId) -> Result<Revision, StoreError> {
    records::find(
        connection,
        "SELECT record FROM workload_revisions WHERE id = ?1",
        [id],
        Resource::Revision,
        id,
    )
}

fn write(connection: &Connection, sql: &str, workload: &Workload) -> Result<(), StoreError> {
    connection.prepare_cached(sql)?.execute(params![
        workload.id,
        (workload.state != Lifecycle::Removed).then_some(&workload.name),
        workload.revision,
        workload.job,
        records::encode(workload)?,
    ])?;
    Ok(())
}

fn insert(connection: &Connection, workload: &Workload) -> Result<(), StoreError> {
    write(connection, INSERT, workload)
}

pub fn save(tx: &Transaction<'_>, workload: &Workload) -> Result<(), StoreError> {
    let old: Option<Workload> = named::get_id(tx, &workload.id)?;
    write(tx, UPDATE, workload)?;
    if let Some(old) = old {
        events::record_changes(tx, &old, workload)?;
    }
    Ok(())
}

pub fn owner(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Option<Workload>, StoreError> {
    records::get(connection, OWNER, [instance])
}

pub fn publisher(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<WorkloadId>, StoreError> {
    let workload: Option<Workload> = records::get(connection, LAUNCH_OWNER, [request])?;
    Ok(workload.and_then(|workload| workload.managed_publications().then_some(workload.id)))
}

pub fn launch_allowed(connection: &Connection, request: RequestId) -> Result<bool, StoreError> {
    let Some(workload) = records::get::<Workload>(connection, LAUNCH_OWNER, [request])? else {
        return Ok(true);
    };
    Ok(workload.state == Lifecycle::Active
        && super::job_groups::admitted(connection, workload.id)?
        && workload.replicas.iter().any(|replica| {
            replica.run_request == request && replica.state == State::Pending
                || matches!(replica.state, State::Bound { .. })
                    && replica.rollout.as_ref().is_some_and(|rollout| {
                        rollout.selection.run_request == request && !rollout.phase.terminal()
                    })
        }))
}

pub fn created(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<Instance>, StoreError> {
    records::get(connection, CREATED, [request])
}

fn manual_stop(connection: &Connection, instance: &Instance) -> Result<bool, StoreError> {
    let operation: Operation = records::decode(&connection.query_row(
        "SELECT record FROM operations WHERE id = ?1",
        [instance.operation],
        |row| row.get::<_, String>(0),
    )?)?;
    Ok(operation.source.is_operator()
        && matches!(
            operation.action,
            OperationKind::Stop | OperationKind::Remove
        ))
}

fn cleanup_request(
    tx: &Transaction<'_>,
    instance: InstanceId,
    request: RequestId,
    action: OperationKind,
) -> Result<Operation, StoreError> {
    let old: Option<Operation> = records::get(
        tx,
        "SELECT record FROM operations WHERE request = ?1",
        [request],
    )?;
    let operator = old.is_some_and(|operation| operation.source.is_operator());
    super::request_in_transaction(
        tx,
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
    pub fn manually_stopped(&self, instance: &Instance) -> Result<bool, StoreError> {
        manual_stop(&self.connection, instance)
    }

    pub fn service_request(
        &mut self,
        instance: InstanceId,
        request: RequestId,
        action: OperationKind,
    ) -> Result<Operation, StoreError> {
        let tx = self.connection.write()?;
        let operation = cleanup_request(&tx, instance, request, action)?;
        tx.commit()?;
        Ok(operation)
    }

    pub fn publication_memory_mib(&self) -> Result<u64, StoreError> {
        let revisions: Vec<Revision> = records::list(&self.connection, PUBLISHED_REVISIONS, [])?;
        let additional: u64 = revisions
            .iter()
            .map(|revision| revision.spec.http.as_ref().map_or(0, Http::memory_mib))
            .sum();
        Ok(revisions.len() as u64 * PUBLISHER_MEMORY_MIB + additional)
    }

    pub fn get_workload_selection(
        &self,
        id: RequestId,
    ) -> Result<Option<DesiredSelection>, StoreError> {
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

    pub fn list_workload_revisions(&self, target: &str) -> Result<Vec<Revision>, StoreError> {
        let workload = find(&self.connection, self.scope, target)?;
        records::list(
            &self.connection,
            "SELECT record FROM workload_revisions WHERE workload = ?1 ORDER BY rowid",
            [workload.id],
        )
    }

    pub fn list_workload_instances(&self, id: WorkloadId) -> Result<Vec<Instance>, StoreError> {
        records::list(&self.connection, INSTANCES, [id])
    }

    pub fn list_workload_images(&self) -> Result<Vec<capsid_protocol::ContentDigest>, StoreError> {
        let stored: Vec<String> = records::values(&self.connection, IMAGES, [])?;
        let mut images = stored
            .into_iter()
            .map(|image| image.parse())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| StoreError::corrupt("instance image identity"))?;
        for source in self.list_revision_sources()? {
            if let AcquisitionState::Ready { resolved, .. } = source.state {
                images.push(resolved.image);
            }
        }
        Ok(images)
    }

    pub fn workload_launch(&self, id: RequestId) -> Result<bool, StoreError> {
        records::exists(
            &self.connection,
            "SELECT EXISTS(SELECT 1 FROM workload_launches WHERE request = ?1)",
            [id],
        )
    }

    pub fn find_workload(
        &self,
        target: impl Into<Target<WorkloadId>>,
    ) -> Result<Workload, StoreError> {
        find(&self.connection, self.scope, target)
    }

    pub fn find_workload_revision(&self, id: RevisionId) -> Result<Revision, StoreError> {
        revision(&self.connection, id)
    }

    pub fn list_workloads(&self) -> Result<Vec<Workload>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM workloads WHERE name IS NOT NULL AND (?1 IS NULL OR project = ?1) ORDER BY rowid",
            [self.scope],
        )
    }

    pub fn list_volume_workloads(&self, volume: VolumeId) -> Result<Vec<WorkloadId>, StoreError> {
        self.list_workloads()?
            .into_iter()
            .map(|workload| {
                let revisions = self.list_workload_revisions(&workload.id.to_string())?;
                Ok(revisions
                    .iter()
                    .any(|revision| revision.mounts.iter().any(|mount| mount.volume == volume))
                    .then_some(workload.id))
            })
            .collect::<Result<Vec<_>, StoreError>>()
            .map(|items| items.into_iter().flatten().collect())
    }
}

#[cfg(test)]
mod tests;
