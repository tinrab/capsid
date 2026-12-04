use capsid_model::{
    AttemptId, CheckpointId, DesiredState, Instance, InstanceId, ObservedState, Operation,
    OperationKind, OperationState, ProjectId, RequestId,
    access::Principal,
    checkpoint::{Checkpoint, CreateRequest, Export, RestoreSource, State},
    restart::{Origin, Phase},
};
use rusqlite::{Connection, params};
use serde::Serialize;
use uuid::Uuid;

use crate::{
    controller::{
        ControllerStore, OPERATION_BY_REQUEST, Resource, StoreError, Target,
        authority::Transaction,
        find_instance,
        projects::quota,
        put_instance, put_operation,
        receipts::{self, RequestKind},
        records, request_in_transaction, workloads, workspaces,
    },
    named::{self, Named},
};

#[derive(Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create {
        selector: String,
        checkpoint: Uuid,
        instance: InstanceId,
        name: Option<String>,
    },
    Restore {
        selector: String,
        checkpoint: Uuid,
        attempt: AttemptId,
    },
    Remove {
        selector: String,
        checkpoint: Uuid,
    },
}

const CATALOG_BUSY: &str = "
    SELECT EXISTS(
        SELECT 1 FROM checkpoints
        WHERE state IN ('creating', 'captured', 'restoring', 'deleting')
    )";

const ALL: &str = "SELECT record FROM checkpoints ORDER BY rowid";

const WORKER_WORK: &str = "
    SELECT record FROM checkpoints
    WHERE instance = ?1 AND (
        state IN ('creating', 'deleting')
        OR (state = 'ready' AND json_extract(record, '$.export') = 'requested')
    )
    ORDER BY rowid";

const PINS_INSTANCE: &str = "
    SELECT EXISTS(
        SELECT 1 FROM checkpoints
        WHERE instance = ?1 AND state <> 'deleted'
    )";

const OPERATION_BUSY: &str = "
    SELECT EXISTS(
        SELECT 1 FROM checkpoints
        WHERE instance = ?1 AND state IN ('creating', 'captured', 'restoring', 'deleting')
    )";

const INSERT_CHECKPOINT: &str =
    "INSERT INTO checkpoints (id, name, instance, state, record, project)
    VALUES (?1, ?2, ?3, json_extract(?4, '$.state.kind'), ?4, json_extract(?4, '$.project'))";

const OPERATION_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM operations WHERE request = ?1)";

impl Named for Checkpoint {
    type Id = CheckpointId;

    const RESOURCE: Resource = Resource::Checkpoint;

    const BY_ID: &'static str =
        "SELECT record FROM checkpoints WHERE id = ?1 AND (?2 IS NULL OR project = ?2)";

    const BY_NAME: &'static str =
        "SELECT record FROM checkpoints WHERE name = ?1 AND (?2 IS NULL OR project = ?2)";
}

fn find(connection: &Connection, id: Uuid) -> Result<Checkpoint, StoreError> {
    named::find_id::<Checkpoint>(connection, &CheckpointId::from_uuid(id))
}

fn save(connection: &Connection, record: &Checkpoint) -> Result<(), StoreError> {
    let name = if matches!(record.state, State::Deleted) {
        None
    } else {
        record.name.as_deref()
    };
    connection.execute(
        "UPDATE checkpoints SET record = ?1, name = ?3, state = json_extract(?1, '$.state.kind')
        WHERE id = ?2",
        params![records::encode(record)?, record.id.to_string(), name],
    )?;
    Ok(())
}

fn fail_operation(
    connection: &Connection,
    request: RequestId,
    reason: String,
) -> Result<(), StoreError> {
    let value: String = connection.query_row(OPERATION_BY_REQUEST, [request], |row| row.get(0))?;
    let mut operation: Operation = records::decode(&value)?;
    operation.state = OperationState::Failed { code: None, reason };
    put_operation(connection, &operation)
}

fn validate_name(name: Option<&str>) -> Result<(), StoreError> {
    if name.is_some_and(|name| {
        name.is_empty()
            || name.len() > 63
            || Uuid::parse_str(name).is_ok()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
    }) {
        return Err(StoreError::invalid(
            "checkpoint name must contain 1..63 letters, digits, underscores, or hyphens",
        ));
    }
    Ok(())
}

pub(crate) fn check_source(connection: &Connection, instance: &Instance) -> Result<(), StoreError> {
    check_standalone(connection, instance)?;
    if !instance.spec.mounts.is_empty() {
        return Err(StoreError::conflict(
            "checkpoints with named volumes are not supported",
        ));
    }
    Ok(())
}

// A running standalone sandbox without shared state other than volumes.
pub(crate) fn check_standalone(
    connection: &Connection,
    instance: &Instance,
) -> Result<(), StoreError> {
    check_standalone_shape(connection, instance)?;
    if instance.desired != DesiredState::Running
        || !matches!(instance.observed, ObservedState::Running { .. })
    {
        return Err(StoreError::conflict(
            "checkpoint requires a running instance",
        ));
    }
    Ok(())
}

// A standalone sandbox in any state: no owner, shared workspaces, private
// network, or managed secrets.
pub(crate) fn check_standalone_shape(
    connection: &Connection,
    instance: &Instance,
) -> Result<(), StoreError> {
    if workloads::owner(connection, instance.id)?.is_some()
        || instance.job_group.is_some()
        || instance.publisher.is_some()
    {
        return Err(StoreError::conflict(
            "checkpoints require a standalone instance",
        ));
    }

    if instance.spec.auto_remove {
        return Err(StoreError::conflict(
            "automatic-removal instances cannot retain checkpoints",
        ));
    }

    if workspaces::protects_instance(connection, instance.id)? {
        return Err(StoreError::conflict(
            "checkpoint requires shared workspace attachments and their cleanup to be released",
        ));
    }

    if !instance.spec.workspaces.is_empty() || !instance.startup_workspaces.is_empty() {
        return Err(StoreError::conflict(
            "checkpoints with shared workspaces are not supported",
        ));
    }

    if instance.spec.private_network.is_some() {
        return Err(StoreError::conflict(
            "checkpoints with private-network attachments are not supported",
        ));
    }

    if !instance.spec.secret_environment.is_empty() {
        return Err(StoreError::conflict(
            "checkpoints with managed-secret references are not supported",
        ));
    }
    Ok(())
}

enum MutationKind {
    Restore,
    Remove,
}

fn mutation_target(
    connection: &Connection,
    scope: Option<ProjectId>,
    target: &str,
    request: RequestId,
    kind: MutationKind,
) -> Result<(Checkpoint, bool), StoreError> {
    let replayed = receipts::replay(
        connection,
        scope,
        RequestKind::Checkpoint,
        request,
        |old: Receipt| match (kind, old) {
            (
                MutationKind::Restore,
                Receipt::Restore {
                    checkpoint,
                    selector,
                    ..
                },
            )
            | (
                MutationKind::Remove,
                Receipt::Remove {
                    checkpoint,
                    selector,
                },
            ) if target == selector || target == checkpoint.to_string() => Some(checkpoint),
            _ => None,
        },
    )?;
    match replayed {
        Some(checkpoint) => Ok((find(connection, checkpoint)?, true)),
        None => Ok((named::find_named(connection, scope, target)?, false)),
    }
}

// Records the first attempt of a fork as a restore of a ready checkpoint, in
// the transaction that creates the forked instance. A fork placed on another
// worker than the source's requests an export of the checkpoint, which that
// worker fetches from the controllers.
pub(crate) fn admit_fork(
    connection: &Connection,
    checkpoint: Uuid,
    fork: &Instance,
) -> Result<(), StoreError> {
    let mut record = find(connection, checkpoint)?;
    if !matches!(record.state, State::Ready) {
        return Err(StoreError::conflict("checkpoint is not ready to fork"));
    }

    let source = find_instance(connection, record.instance)?;
    if source.worker != fork.worker && record.export.is_none() {
        request_export(&mut record, &source)?;
    }

    record.restores.push(fork.attempt);
    save(connection, &record)
}

fn request_export(record: &mut Checkpoint, source: &Instance) -> Result<(), StoreError> {
    if source.worker.is_none() {
        return Err(StoreError::conflict(
            "a checkpoint captured on the controller host is restored only there",
        ));
    }

    if !matches!(record.state, State::Ready) {
        return Err(StoreError::conflict("checkpoint is not ready to export"));
    }

    record.export = Some(Export::Requested);
    Ok(())
}

pub(crate) fn restore_source(
    connection: &Connection,
    instance: InstanceId,
    attempt: AttemptId,
) -> Result<Option<RestoreSource>, StoreError> {
    let all: Vec<Checkpoint> = records::list(connection, ALL, [])?;
    Ok(all
        .into_iter()
        .find(|record| record.restores.contains(&attempt))
        .map(|record| RestoreSource {
            fork: record.instance != instance,
            checkpoint: record.id,
            source_attempt: record.source_attempt,
        }))
}

// The work a worker does for checkpoints of an instance it runs: capture
// while creating, delete the files while deleting. The worker needs only
// the identity and the state.
pub(crate) fn worker_work(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Vec<Checkpoint>, StoreError> {
    let records: Vec<Checkpoint> = records::list(connection, WORKER_WORK, [instance])?;
    Ok(records
        .into_iter()
        .map(|mut record| {
            record.last_error = None;
            record.manifest = None;
            record.restores.clear();
            record
        })
        .collect())
}

// Applies a worker's progress on that work to the accepted records.
pub(crate) fn observe_worker(
    connection: &Connection,
    instance: InstanceId,
    reported: &[Checkpoint],
) -> Result<(), StoreError> {
    for report in reported {
        let mut record = find(connection, report.id)?;
        if record.instance != instance || record.source_attempt != report.source_attempt {
            return Err(StoreError::conflict(
                "worker checkpoint progress belongs to another instance",
            ));
        }

        let state = match (&record.state, &report.state) {
            (State::Creating, State::Captured) => {
                record.manifest.clone_from(&report.manifest);
                State::Captured
            }
            (State::Creating, State::Failed { .. } | State::Creating) => report.state.clone(),
            (State::Deleting, State::Deleted) => {
                record.manifest = None;
                State::Deleted
            }
            _ => continue,
        };
        if state == record.state && record.last_error == report.last_error {
            continue;
        }

        record.state = state;
        record.last_error.clone_from(&report.last_error);
        observe(connection, &record)?;
    }
    Ok(())
}

// Records a checkpoint of a running instance and the stop that captures it.
pub(crate) fn insert(
    tx: &Transaction<'_>,
    request: &CreateRequest,
    instance: &Instance,
    created_by: Option<Principal>,
) -> Result<Checkpoint, StoreError> {
    if records::exists(tx, OPERATION_EXISTS, [request.request_id])? {
        return Err(StoreError::conflict(
            "request ID belongs to an existing instance operation",
        ));
    }

    validate_name(request.name.as_deref())?;
    check_source(tx, instance)?;
    if records::exists(tx, CATALOG_BUSY, [])? {
        return Err(StoreError::busy(
            "another checkpoint operation is still in progress",
        ));
    }

    request_in_transaction(
        tx,
        instance.id,
        request.request_id,
        OperationKind::Stop,
        Origin::Operator,
    )?;
    let record = Checkpoint {
        created_by,
        project: instance.project,
        last_error: None,
        id: Uuid::new_v4(),
        name: request.name.clone(),
        instance: instance.id,
        source_attempt: instance.attempt,
        create_request: request.request_id,
        state: State::Creating,
        manifest: None,
        restores: Vec::new(),
        export: None,
    };
    tx.execute(
        INSERT_CHECKPOINT,
        params![
            record.id.to_string(),
            record.name,
            record.instance,
            records::encode(&record)?
        ],
    )?;
    receipts::insert(
        tx,
        Some(instance.project),
        RequestKind::Checkpoint,
        request.request_id,
        &Receipt::Create {
            selector: request.instance.clone(),
            checkpoint: record.id,
            instance: record.instance,
            name: record.name.clone(),
        },
    )?;
    Ok(record)
}

pub(crate) fn pins_instance(
    connection: &Connection,
    instance: InstanceId,
) -> Result<bool, StoreError> {
    records::exists(connection, PINS_INSTANCE, [instance])
}

pub(crate) fn operation_busy(
    connection: &Connection,
    instance: InstanceId,
) -> Result<bool, StoreError> {
    records::exists(connection, OPERATION_BUSY, [instance])
}

impl ControllerStore {
    pub fn checkpoint_restore_target(
        &self,
        target: &str,
        request: RequestId,
    ) -> Result<Checkpoint, StoreError> {
        mutation_target(
            &self.connection,
            self.scope,
            target,
            request,
            MutationKind::Restore,
        )
        .map(|(record, _)| record)
    }

    pub fn checkpoint_remove_target(
        &self,
        target: &str,
        request: RequestId,
    ) -> Result<Checkpoint, StoreError> {
        mutation_target(
            &self.connection,
            self.scope,
            target,
            request,
            MutationKind::Remove,
        )
        .map(|(record, _)| record)
    }

    pub fn replay_create_checkpoint(
        &self,
        request: &CreateRequest,
    ) -> Result<Option<Checkpoint>, StoreError> {
        receipts::replay(
            &self.connection,
            self.scope,
            RequestKind::Checkpoint,
            request.request_id,
            |old: Receipt| match old {
                Receipt::Create {
                    checkpoint,
                    selector,
                    name,
                    ..
                } if selector == request.instance && name == request.name => Some(checkpoint),
                _ => None,
            },
        )?
        .map(|checkpoint| find(&self.connection, checkpoint))
        .transpose()
    }

    pub fn list_checkpoints(&self) -> Result<Vec<Checkpoint>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM checkpoints WHERE ?1 IS NULL OR project = ?1 ORDER BY rowid",
            [self.scope],
        )
    }

    pub fn find_checkpoint(
        &self,
        target: impl Into<Target<CheckpointId>>,
    ) -> Result<Checkpoint, StoreError> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn checkpoint_busy(&self, instance: InstanceId) -> Result<bool, StoreError> {
        operation_busy(&self.connection, instance)
    }

    pub fn checkpoint_pins_attempt(&self, attempt: AttemptId) -> Result<bool, StoreError> {
        Ok(self.list_checkpoints()?.iter().any(|record| {
            record.source_attempt == attempt && !matches!(record.state, State::Deleted)
        }))
    }

    pub fn checkpoint_restore(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
    ) -> Result<Option<RestoreSource>, StoreError> {
        restore_source(&self.connection, instance, attempt)
    }

    pub fn create_checkpoint(&mut self, request: &CreateRequest) -> Result<Checkpoint, StoreError> {
        if let Some(record) = self.replay_create_checkpoint(request)? {
            return Ok(record);
        }

        let instance = self.find_instance(&request.instance)?;
        if request.request_id.is_internal() {
            return Err(StoreError::conflict(
                "checkpoint requires an operator request identity",
            ));
        }

        let tx = self.connection.write()?;
        // A move's checkpoint replaces nothing the project keeps, so only an
        // operator's checkpoint is held to the snapshot quota.
        quota::admit(
            &tx,
            instance.project,
            &quota::capture_estimate(&instance.spec),
        )?;
        let record = insert(&tx, request, &instance, self.actor.clone())?;
        tx.commit()?;
        Ok(record)
    }

    pub fn restore_checkpoint(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Checkpoint, StoreError> {
        let tx = self.connection.write()?;
        let (mut record, replayed) =
            mutation_target(&tx, self.scope, target, request, MutationKind::Restore)?;
        if replayed {
            return Ok(record);
        }

        if records::exists(&tx, OPERATION_EXISTS, [request])? {
            return Err(StoreError::conflict(
                "request ID belongs to an existing instance operation",
            ));
        }

        if !matches!(record.state, State::Ready) {
            return Err(StoreError::conflict("checkpoint is not ready for restore"));
        }

        if records::exists(&tx, CATALOG_BUSY, [])? {
            return Err(StoreError::busy(
                "another checkpoint operation is still in progress",
            ));
        }

        let operation = request_in_transaction(
            &tx,
            record.instance,
            request,
            OperationKind::Start,
            Origin::Operator,
        )?;
        let instance = find_instance(&tx, record.instance)?;
        if operation.instance != instance.id {
            return Err(StoreError::conflict(
                "restore operation belongs to another instance",
            ));
        }

        record.restores.push(instance.attempt);
        record.state = State::Restoring {
            request_id: request,
            attempt: instance.attempt,
        };
        save(&tx, &record)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Checkpoint,
            request,
            &Receipt::Restore {
                selector: target.into(),
                checkpoint: record.id,
                attempt: instance.attempt,
            },
        )?;
        tx.commit()?;
        Ok(record)
    }

    pub fn remove_checkpoint(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Checkpoint, StoreError> {
        let tx = self.connection.write()?;
        let (mut record, replayed) =
            mutation_target(&tx, self.scope, target, request, MutationKind::Remove)?;
        if replayed {
            return Ok(record);
        }

        if record.state.busy() {
            return Err(StoreError::conflict(
                "checkpoint operation still owns its files",
            ));
        }

        if records::exists(&tx, CATALOG_BUSY, [])? {
            return Err(StoreError::busy(
                "another checkpoint operation is still in progress",
            ));
        }

        if !matches!(record.state, State::Deleted) {
            record.state = State::Deleting;
            save(&tx, &record)?;
        }

        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Checkpoint,
            request,
            &Receipt::Remove {
                selector: target.into(),
                checkpoint: record.id,
            },
        )?;
        tx.commit()?;
        Ok(record)
    }

    // Asks the worker that holds the checkpoint to copy it to the controllers.
    pub fn export_checkpoint(&mut self, target: &str) -> Result<Checkpoint, StoreError> {
        let tx = self.connection.write()?;
        let mut record: Checkpoint = named::find_named(&tx, self.scope, target)?;
        if record.export.is_none() {
            let source = find_instance(&tx, record.instance)?;
            request_export(&mut record, &source)?;
            save(&tx, &record)?;
        }

        tx.commit()?;
        Ok(record)
    }

    pub fn finish_checkpoint_export(&mut self, id: Uuid) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut record = find(&tx, id)?;
        if record.export != Some(Export::Requested) {
            return Err(StoreError::conflict("checkpoint export was not requested"));
        }

        record.export = Some(Export::Ready);
        save(&tx, &record)?;
        tx.commit()?;
        Ok(())
    }

    pub fn observe_checkpoint(&mut self, record: &Checkpoint) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        observe(&tx, record)?;
        tx.commit()?;
        Ok(())
    }
}

fn observe(tx: &Connection, record: &Checkpoint) -> Result<(), StoreError> {
    let old = find(tx, record.id)?;
    // A fork may have added a restore since the observer read the record.
    if old.instance != record.instance
        || old.source_attempt != record.source_attempt
        || old.create_request != record.create_request
        || !old.restores.starts_with(&record.restores)
    {
        return Err(StoreError::conflict(
            "checkpoint observation changed its accepted owner",
        ));
    }

    let mut record = record.clone();
    record.restores = old.restores;
    save(tx, &record)?;
    if let State::Failed { error, .. } = &record.state {
        fail_operation(tx, record.create_request, error.clone())?;
    }

    if let State::Failed {
        source_running: true,
        ..
    } = record.state
    {
        let mut instance = find_instance(tx, record.instance)?;
        if instance.attempt == record.source_attempt && instance.desired == DesiredState::Stopped {
            instance.desired = DesiredState::Running;
            instance.restart.phase = if instance.spec.restart.is_never() {
                Phase::Disabled
            } else {
                Phase::Watching {
                    running_since: None,
                }
            };
            put_instance(tx, &instance)?;
        }
    }

    if let State::Restoring {
        attempt,
        request_id,
    } = old.state
        && matches!(record.state, State::Ready)
        && record.last_error.is_some()
    {
        let mut instance = find_instance(tx, record.instance)?;
        if instance.attempt == attempt {
            instance.desired = DesiredState::Stopped;
            instance.restart.phase = Phase::Suspended;
            put_instance(tx, &instance)?;
            fail_operation(
                tx,
                request_id,
                record.last_error.clone().unwrap_or_default(),
            )?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests;
