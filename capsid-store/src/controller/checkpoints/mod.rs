pub(crate) mod keys;

use std::collections::{BTreeMap, BTreeSet};

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, CheckpointId, DesiredState, Instance, InstanceId, NAME, NodeId, ObservedState,
    OperationKind, OperationState, RequestId, Runtime,
    access::Principal,
    checkpoint::{Checkpoint, CheckpointRoute, CreateRequest, Export, RestoreSource, State},
    restart::{Origin, Phase},
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore,
        instances::{
            self, find_operation_for_request, request_in_transaction, update_instance,
            update_operation,
        },
        projects::quota,
        workloads, workspaces,
    },
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create {
        selector: String,
        checkpoint: CheckpointId,
        instance: InstanceId,
        name: Option<String>,
    },
    Restore {
        selector: String,
        checkpoint: CheckpointId,
        attempt: AttemptId,
    },
    Remove {
        selector: String,
        checkpoint: CheckpointId,
    },
}

const ALL: &str = "SELECT record FROM checkpoints ORDER BY rowid";

const WORKER_WORK: &str = "
    SELECT record FROM checkpoints
    WHERE instance = ?1 AND (
        state IN ('creating', 'deleting')
        OR (state = 'ready' AND json_extract(record, '$.export') = 'requested')
    )
    ORDER BY rowid";

// An in-place checkpoint being deleted no longer holds its instance, which
// it was only ever restored into.
const PINS_INSTANCE: &str = "
    SELECT EXISTS(
        SELECT 1 FROM checkpoints
        WHERE instance = ?1 AND state <> 'deleted'
            AND NOT (state = 'deleting' AND json_extract(record, '$.in_place') = 1)
    )";

const IN_PLACE: &str = "
    SELECT record FROM checkpoints
    WHERE instance = ?1 AND state <> 'deleted' AND json_extract(record, '$.in_place')
    ORDER BY rowid";

// An idle checkpoint is deleted after its sandbox resumed from it, so its
// deletion leaves the running instance alone; it still pins the instance
// until the files are gone.
const OPERATION_BUSY: &str = "
    SELECT EXISTS(
        SELECT 1 FROM checkpoints
        WHERE instance = ?1 AND (
            state IN ('creating', 'captured', 'restoring')
            OR (state = 'deleting' AND COALESCE(json_extract(record, '$.in_place'), 0) = 0)
        )
    )";

const INSERT_CHECKPOINT: &str = "
    INSERT INTO checkpoints (id, name, instance, state, record, project)
    VALUES (?1, ?2, ?3, json_extract(?4, '$.state.kind'), ?4, json_extract(?4, '$.project'))";

const OF_INSTANCE: &str = "SELECT record FROM checkpoints WHERE instance = ?1 ORDER BY rowid";

const OPERATION_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM operations WHERE request = ?1)";

const UPDATE_CHECKPOINT: &str = "
    UPDATE checkpoints SET record = ?1, name = ?3, state = json_extract(?1, '$.state.kind')
    WHERE id = ?2";

const SETTLING: &str = "
    SELECT record FROM checkpoints WHERE state IN ('captured', 'restoring') ORDER BY rowid";

const LIST_CHECKPOINTS: &str = concat!(
    "
    SELECT record FROM checkpoints
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY rowid"
);

impl Named for Checkpoint {
    type Id = CheckpointId;

    const RESOURCE: Resource = Resource::Checkpoint;

    const BY_ID: &'static str = concat!(
        "
        SELECT record FROM checkpoints
        WHERE id = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );

    const BY_NAME: &'static str = concat!(
        "
        SELECT record FROM checkpoints
        WHERE name = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );
}

fn find(connection: &Connection, id: CheckpointId) -> Result<Checkpoint> {
    named::find_id::<Checkpoint>(connection, &id)
}

fn update_checkpoint(connection: &Connection, record: &Checkpoint) -> Result<()> {
    let name = if matches!(record.state, State::Deleted) {
        None
    } else {
        record.name.as_deref()
    };
    records::update(
        connection,
        UPDATE_CHECKPOINT,
        params![records::encode(record)?, record.id, name],
        Resource::Checkpoint,
        record.id,
    )
}

fn fail_operation(connection: &Connection, request: RequestId, reason: String) -> Result<()> {
    let mut operation = find_operation_for_request(connection, request)?;
    operation.state = OperationState::Failed {
        category: None,
        reason,
    };
    update_operation(connection, &operation)
}

fn validate_name(name: Option<&str>) -> Result<()> {
    if let Some(name) = name {
        NAME.validate(name)?;
    }
    Ok(())
}

// Volumes stay attached to their instance, so only an in-place checkpoint
// may include them.
pub(crate) fn check_source(
    connection: &Connection,
    instance: &Instance,
    in_place: bool,
) -> Result<()> {
    check_standalone(connection, instance)?;
    if !in_place && !instance.spec.mounts.is_empty() {
        return Err(StoreError::conflict(
            "checkpoints with named volumes are not supported",
        ));
    }
    Ok(())
}

// A running standalone sandbox without shared state other than volumes.
pub(crate) fn check_standalone(connection: &Connection, instance: &Instance) -> Result<()> {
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

// A standalone Firecracker sandbox in any state: no owner, shared
// workspaces, or private network.
pub(crate) fn check_standalone_shape(connection: &Connection, instance: &Instance) -> Result<()> {
    if instance.spec.runtime != Runtime::Firecracker {
        return Err(StoreError::conflict(format!(
            "checkpoints and moves take a Firecracker sandbox; the {} runtime cannot save a process's memory",
            instance.spec.runtime
        )));
    }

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

    if !instance.spec.datasets.is_empty() {
        return Err(StoreError::conflict(
            "checkpoints of a VM that mounts datasets are not supported",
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
    scope: Scope,
    target: &Target<CheckpointId>,
    request: RequestId,
    kind: MutationKind,
) -> Result<(Checkpoint, bool)> {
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
            ) if target.matches(&checkpoint, &selector) => Some(checkpoint),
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
// worker reads the checkpoint from its holder.
pub(crate) fn admit_fork(
    connection: &Connection,
    checkpoint: CheckpointId,
    fork: &Instance,
) -> Result<()> {
    let mut record = find(connection, checkpoint)?;
    if !matches!(record.state, State::Ready) {
        return Err(StoreError::conflict("checkpoint is not ready to fork"));
    }

    if record.in_place {
        return Err(StoreError::conflict(
            "an idle checkpoint restores only into its own sandbox",
        ));
    }

    record.restores.push(fork.attempt);
    update_checkpoint(connection, &record)
}

fn request_export(record: &mut Checkpoint) -> Result<()> {
    if record.in_place {
        return Err(StoreError::conflict(
            "an idle checkpoint never leaves its worker",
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
) -> Result<Option<RestoreSource>> {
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
) -> Result<Vec<Checkpoint>> {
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
) -> Result<()> {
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
    tx: &Connection,
    request: &CreateRequest,
    instance: &Instance,
    created_by: Option<Principal>,
    in_place: bool,
) -> Result<Checkpoint> {
    // A restored guest would hold the password of a user the attempt's end
    // dropped.
    if !instance.spec.secrets.credentials.is_empty() {
        return Err(StoreError::conflict(
            "an instance with issued credentials cannot be checkpointed or moved",
        ));
    }

    if records::exists(tx, OPERATION_EXISTS, [request.request_id])? {
        return Err(StoreError::conflict(
            "request ID belongs to an existing instance operation",
        ));
    }

    validate_name(request.name.as_deref())?;
    check_source(tx, instance, in_place)?;
    if operation_busy(tx, instance.id)? {
        return Err(StoreError::busy(
            "another checkpoint operation of the instance is still in progress",
        ));
    }

    request_in_transaction(
        tx,
        None,
        instance.id,
        request.request_id,
        OperationKind::Stop,
        // The controller captures an idle checkpoint on its own.
        if in_place {
            Origin::Rollout
        } else {
            Origin::Operator
        },
    )?;
    let record = Checkpoint {
        created_by,
        project: instance.project,
        last_error: None,
        id: CheckpointId::new(),
        name: request.name.clone(),
        instance: instance.id,
        holder: instance.worker,
        source_attempt: instance.attempt,
        create_request: request.request_id,
        state: State::Creating,
        manifest: None,
        restores: Vec::new(),
        export: None,
        in_place,
    };
    records::execute(
        tx,
        INSERT_CHECKPOINT,
        params![
            record.id,
            record.name,
            record.instance,
            records::encode(&record)?
        ],
    )?;
    receipts::insert(
        tx,
        Scope::Project(instance.project),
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

pub(crate) fn pins_instance(connection: &Connection, instance: InstanceId) -> Result<bool> {
    records::exists(connection, PINS_INSTANCE, [instance])
}

pub(crate) fn operation_busy(connection: &Connection, instance: InstanceId) -> Result<bool> {
    records::exists(connection, OPERATION_BUSY, [instance])
}

// Discards the instance's in-place checkpoints once something other than a
// restore changes what it would resume into: a move, or a volume restored
// from a backup. A lost worker took their files with it.
pub(crate) fn discard_in_place(tx: &Connection, instance: InstanceId, lost: bool) -> Result<()> {
    let records: Vec<Checkpoint> = records::list(tx, IN_PLACE, [instance])?;
    for mut record in records {
        if lost {
            record.manifest = None;
            record.state = State::Deleted;
        } else if matches!(record.state, State::Ready) {
            record.state = State::Deleting;
        } else {
            continue;
        }

        update_checkpoint(tx, &record)?;
    }
    Ok(())
}

impl ControllerStore {
    pub fn checkpoint_restore_target(
        &self,
        target: impl Into<Target<CheckpointId>>,
        request: RequestId,
    ) -> Result<Checkpoint> {
        let target = target.into();
        mutation_target(
            &self.connection,
            self.scope,
            &target,
            request,
            MutationKind::Restore,
        )
        .map(|(record, _)| record)
    }

    pub fn checkpoint_remove_target(
        &self,
        target: impl Into<Target<CheckpointId>>,
        request: RequestId,
    ) -> Result<Checkpoint> {
        let target = target.into();
        mutation_target(
            &self.connection,
            self.scope,
            &target,
            request,
            MutationKind::Remove,
        )
        .map(|(record, _)| record)
    }

    pub fn replay_create_checkpoint(&self, request: &CreateRequest) -> Result<Option<Checkpoint>> {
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

    // The checkpoints whose next state depends on their instance.
    pub fn list_settling_checkpoints(&self) -> Result<Vec<Checkpoint>> {
        records::list(&self.connection, SETTLING, [])
    }

    pub fn list_checkpoints(&self) -> Result<Vec<Checkpoint>> {
        records::list(&self.connection, LIST_CHECKPOINTS, [self.scope.glob()])
    }

    pub fn find_checkpoint(&self, target: impl Into<Target<CheckpointId>>) -> Result<Checkpoint> {
        named::find_named(&self.connection, self.scope, target)
    }

    // The checkpoints that `node` holds and another worker restores, or that
    // `node` restores from another holder, with the workers that read them.
    pub fn checkpoint_routes(&self, node: NodeId) -> Result<Vec<CheckpointRoute>> {
        let workers: BTreeMap<AttemptId, NodeId> = instances::live(&self.connection, Scope::All)?
            .into_iter()
            .map(|instance| (instance.attempt, instance.worker))
            .collect();
        let records: Vec<Checkpoint> = records::list(&self.connection, ALL, [])?;
        Ok(records
            .into_iter()
            .filter(|record| matches!(record.state, State::Ready | State::Restoring { .. }))
            .filter_map(|record| {
                let readers: BTreeSet<NodeId> = record
                    .restores
                    .iter()
                    .filter_map(|attempt| workers.get(attempt).copied())
                    .filter(|reader| *reader != record.holder)
                    .collect();
                (record.holder == node || readers.contains(&node)).then(|| CheckpointRoute {
                    checkpoint: record.id,
                    holder: record.holder,
                    readers: readers.into_iter().collect(),
                })
            })
            .filter(|route| !route.readers.is_empty())
            .collect())
    }

    pub fn checkpoint_busy(&self, instance: InstanceId) -> Result<bool> {
        operation_busy(&self.connection, instance)
    }

    pub fn checkpoint_restore(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
    ) -> Result<Option<RestoreSource>> {
        restore_source(&self.connection, instance, attempt)
    }

    pub fn create_checkpoint(&mut self, request: &CreateRequest) -> Result<Checkpoint> {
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
            self.home,
            instance.project,
            &quota::capture_estimate(&instance.spec),
        )?;
        let record = insert(&tx, request, &instance, self.actor.clone(), false)?;
        tx.commit()?;
        Ok(record)
    }

    // A durable sandbox's idle checkpoint, held to the snapshot quota as an
    // operator's is, since it stays until the next request.
    pub(crate) fn create_idle_checkpoint(
        &mut self,
        request: RequestId,
        instance: &Instance,
    ) -> Result<Checkpoint> {
        let tx = self.connection.write()?;
        let existing: Vec<Checkpoint> = records::list(&tx, OF_INSTANCE, [instance.id])?;
        if let Some(record) = existing
            .into_iter()
            .find(|record| record.create_request == request)
        {
            return Ok(record);
        }

        quota::admit(
            &tx,
            self.home,
            instance.project,
            &quota::capture_estimate(&instance.spec),
        )?;
        let record = insert(
            &tx,
            &CreateRequest {
                request_id: request,
                instance: instance.id.to_string(),
                name: None,
            },
            instance,
            None,
            true,
        )?;
        tx.commit()?;
        Ok(record)
    }

    pub fn restore_checkpoint(
        &mut self,
        target: impl Into<Target<CheckpointId>>,
        request: RequestId,
    ) -> Result<Checkpoint> {
        self.restore(target.into(), request, Origin::Operator)
    }

    // The restore a durable sandbox's next request asks for.
    pub(crate) fn restore_idle_checkpoint(
        &mut self,
        id: CheckpointId,
        request: RequestId,
    ) -> Result<Checkpoint> {
        self.restore(id.into(), request, Origin::Rollout)
    }

    fn restore(
        &mut self,
        target: Target<CheckpointId>,
        request: RequestId,
        origin: Origin<'_>,
    ) -> Result<Checkpoint> {
        let tx = self.connection.write()?;
        let (mut record, replayed) =
            mutation_target(&tx, self.scope, &target, request, MutationKind::Restore)?;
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

        if operation_busy(&tx, record.instance)? {
            return Err(StoreError::busy(
                "another checkpoint operation of the instance is still in progress",
            ));
        }

        if record.in_place
            && instances::find(&tx, record.instance)?.attempt != record.source_attempt
        {
            return Err(StoreError::conflict(
                "the sandbox ran again after its idle checkpoint",
            ));
        }

        let operation = request_in_transaction(
            &tx,
            self.home,
            record.instance,
            request,
            OperationKind::Start,
            origin,
        )?;
        let instance = instances::find(&tx, record.instance)?;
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
        update_checkpoint(&tx, &record)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Checkpoint,
            request,
            &Receipt::Restore {
                selector: target.to_string(),
                checkpoint: record.id,
                attempt: instance.attempt,
            },
        )?;
        tx.commit()?;
        Ok(record)
    }

    pub fn remove_checkpoint(
        &mut self,
        target: impl Into<Target<CheckpointId>>,
        request: RequestId,
    ) -> Result<Checkpoint> {
        let target = target.into();
        let tx = self.connection.write()?;
        let (mut record, replayed) =
            mutation_target(&tx, self.scope, &target, request, MutationKind::Remove)?;
        if replayed {
            return Ok(record);
        }

        if record.state.busy() {
            return Err(StoreError::conflict(
                "checkpoint operation still owns its files",
            ));
        }

        if !matches!(record.state, State::Deleted) {
            record.state = State::Deleting;
            update_checkpoint(&tx, &record)?;
        }

        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Checkpoint,
            request,
            &Receipt::Remove {
                selector: target.to_string(),
                checkpoint: record.id,
            },
        )?;
        tx.commit()?;
        Ok(record)
    }

    // Asks the worker that holds the checkpoint to copy it to the controllers.
    pub fn export_checkpoint(
        &mut self,
        target: impl Into<Target<CheckpointId>>,
    ) -> Result<Checkpoint> {
        let target = target.into();
        let tx = self.connection.write()?;
        let mut record: Checkpoint = named::find_named(&tx, self.scope, &target)?;
        if record.export.is_none() {
            request_export(&mut record)?;
            update_checkpoint(&tx, &record)?;
        }

        tx.commit()?;
        Ok(record)
    }

    pub fn finish_checkpoint_export(&mut self, id: CheckpointId) -> Result<()> {
        let tx = self.connection.write()?;
        let mut record = find(&tx, id)?;
        if record.export != Some(Export::Requested) {
            return Err(StoreError::conflict("checkpoint export was not requested"));
        }

        record.export = Some(Export::Ready);
        update_checkpoint(&tx, &record)?;
        tx.commit()?;
        Ok(())
    }

    pub fn observe_checkpoint(&mut self, record: &Checkpoint) -> Result<()> {
        let tx = self.connection.write()?;
        observe(&tx, record)?;
        tx.commit()?;
        Ok(())
    }
}

fn observe(tx: &Connection, record: &Checkpoint) -> Result<()> {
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
    update_checkpoint(tx, &record)?;
    if let State::Failed { error, .. } = &record.state {
        fail_operation(tx, record.create_request, error.clone())?;
    }

    if let State::Failed {
        source_running: true,
        ..
    } = record.state
    {
        let mut instance = instances::find(tx, record.instance)?;
        if instance.attempt == record.source_attempt && instance.desired == DesiredState::Stopped {
            instance.desired = DesiredState::Running;
            instance.restart.phase = if instance.spec.restart.is_never() {
                Phase::Disabled
            } else {
                Phase::Watching {
                    running_since: None,
                }
            };
            update_instance(tx, &instance)?;
        }
    }

    if let State::Restoring {
        attempt,
        request_id,
    } = old.state
        && matches!(record.state, State::Ready)
        && record.last_error.is_some()
    {
        let mut instance = instances::find(tx, record.instance)?;
        if instance.attempt == attempt {
            instance.desired = DesiredState::Stopped;
            instance.restart.phase = Phase::Suspended;
            update_instance(tx, &instance)?;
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
