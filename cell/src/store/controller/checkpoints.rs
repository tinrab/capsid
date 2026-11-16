use std::str::FromStr;

use rusqlite::{
    Connection, ToSql, params,
    types::{ToSqlOutput, Value},
};
use serde::Serialize;
use uuid::Uuid;

use super::{
    ControllerStore, OPERATION_BY_REQUEST, Resource, StoreError, find_instance, put_instance,
    put_operation,
    receipts::{self, RequestKind},
    records::{self, Named},
    request_in_transaction, workloads, workspaces,
};
use crate::{
    checkpoint::{Checkpoint, CreateRequest, State},
    domain::{
        AttemptId, DesiredState, Instance, InstanceId, ObservedState, Operation, OperationKind,
        OperationState, RequestId, restart::Phase,
    },
    restart::Origin,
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
    "INSERT INTO checkpoints (id, name, instance, state, record) VALUES (?1, ?2, ?3, ?4, ?5)";

const OPERATION_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM operations WHERE request = ?1)";

pub(crate) struct CheckpointId(Uuid);

impl FromStr for CheckpointId {
    type Err = uuid::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(value).map(Self)
    }
}

impl ToSql for CheckpointId {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Owned(Value::Text(self.0.to_string())))
    }
}

impl Named for Checkpoint {
    type Id = CheckpointId;

    const RESOURCE: Resource = Resource::Checkpoint;

    const BY_ID: &'static str = "SELECT record FROM checkpoints WHERE id = ?1";

    const BY_NAME: &'static str = "SELECT record FROM checkpoints WHERE name = ?1";
}

fn find(connection: &Connection, id: Uuid) -> Result<Checkpoint, StoreError> {
    records::find(
        connection,
        Checkpoint::BY_ID,
        [CheckpointId(id)],
        Resource::Checkpoint,
        id,
    )
}

fn save(connection: &Connection, record: &Checkpoint) -> Result<(), StoreError> {
    let name = if matches!(record.state, State::Deleted) {
        None
    } else {
        record.name.as_deref()
    };
    connection.execute(
        "UPDATE checkpoints SET record = ?1, name = ?3, state = ?4 WHERE id = ?2",
        params![
            records::encode(record)?,
            record.id.to_string(),
            name,
            record.state.kind()
        ],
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
        return Err(StoreError::Conflict(
            "checkpoint name must contain 1..63 letters, digits, underscores, or hyphens".into(),
        ));
    }
    Ok(())
}

fn check_source(connection: &Connection, instance: &Instance) -> Result<(), StoreError> {
    if instance.worker.is_some()
        || workloads::owner(connection, instance.id)?.is_some()
        || instance.job_group.is_some()
        || instance.publisher.is_some()
    {
        return Err(StoreError::Conflict(
            "checkpoints require a standalone local instance".into(),
        ));
    }

    if instance.spec.auto_remove {
        return Err(StoreError::Conflict(
            "automatic-removal instances cannot retain checkpoints".into(),
        ));
    }

    if workspaces::protects_instance(connection, instance.id)? {
        return Err(StoreError::Conflict(
            "checkpoint requires shared workspace attachments and their cleanup to be released"
                .into(),
        ));
    }

    if !instance.spec.mounts.is_empty() {
        return Err(StoreError::Conflict(
            "checkpoints with named volumes are not supported".into(),
        ));
    }

    if !instance.spec.workspaces.is_empty() || !instance.startup_workspaces.is_empty() {
        return Err(StoreError::Conflict(
            "checkpoints with shared workspaces are not supported".into(),
        ));
    }

    if instance.spec.private_network.is_some() {
        return Err(StoreError::Conflict(
            "checkpoints with private-network attachments are not supported".into(),
        ));
    }

    if !instance.spec.secret_environment.is_empty() {
        return Err(StoreError::Conflict(
            "checkpoints with managed-secret references are not supported".into(),
        ));
    }

    if instance.desired != DesiredState::Running
        || !matches!(instance.observed, ObservedState::Running { .. })
    {
        return Err(StoreError::Conflict(
            "checkpoint requires a running instance".into(),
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
    target: &str,
    request: RequestId,
    kind: MutationKind,
) -> Result<Checkpoint, StoreError> {
    match (
        kind,
        receipts::get::<Receipt>(connection, RequestKind::Checkpoint, request)?,
    ) {
        (_, None) => records::find_named(connection, target),
        (
            MutationKind::Restore,
            Some(Receipt::Restore {
                checkpoint,
                selector,
                ..
            }),
        )
        | (
            MutationKind::Remove,
            Some(Receipt::Remove {
                checkpoint,
                selector,
            }),
        ) if target == selector || target == checkpoint.to_string() => find(connection, checkpoint),
        _ => Err(StoreError::Conflict(
            "request ID belongs to another checkpoint operation or target".into(),
        )),
    }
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
    pub(crate) fn checkpoint_restore_target(
        &self,
        target: &str,
        request: RequestId,
    ) -> Result<Checkpoint, StoreError> {
        mutation_target(&self.connection, target, request, MutationKind::Restore)
    }

    pub(crate) fn checkpoint_remove_target(
        &self,
        target: &str,
        request: RequestId,
    ) -> Result<Checkpoint, StoreError> {
        mutation_target(&self.connection, target, request, MutationKind::Remove)
    }

    pub(crate) fn replay_create_checkpoint(
        &self,
        request: &CreateRequest,
    ) -> Result<Option<Checkpoint>, StoreError> {
        match receipts::get::<Receipt>(
            &self.connection,
            RequestKind::Checkpoint,
            request.request_id,
        )? {
            None => Ok(None),
            Some(Receipt::Create {
                checkpoint,
                selector,
                name,
                ..
            }) if selector == request.instance && name == request.name => {
                find(&self.connection, checkpoint).map(Some)
            }
            _ => Err(StoreError::Conflict(
                "request ID belongs to another checkpoint operation".into(),
            )),
        }
    }

    pub fn list_checkpoints(&self) -> Result<Vec<Checkpoint>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM checkpoints ORDER BY rowid",
            [],
        )
    }

    pub fn find_checkpoint(&self, target: &str) -> Result<Checkpoint, StoreError> {
        records::find_named(&self.connection, target)
    }

    pub fn checkpoint_busy(&self, instance: InstanceId) -> Result<bool, StoreError> {
        operation_busy(&self.connection, instance)
    }

    pub(crate) fn checkpoint_pins_attempt(&self, attempt: AttemptId) -> Result<bool, StoreError> {
        Ok(self.list_checkpoints()?.iter().any(|record| {
            record.source_attempt == attempt && !matches!(record.state, State::Deleted)
        }))
    }

    pub(crate) fn checkpoint_restore(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
    ) -> Result<Option<crate::checkpoint::restore::Intent>, StoreError> {
        Ok(self
            .list_checkpoints()?
            .into_iter()
            .find(|record| record.instance == instance && record.restores.contains(&attempt))
            .map(|record| crate::checkpoint::restore::Intent {
                checkpoint: record.id,
                source_attempt: record.source_attempt,
            }))
    }

    pub fn create_checkpoint(&mut self, request: &CreateRequest) -> Result<Checkpoint, StoreError> {
        if let Some(record) = self.replay_create_checkpoint(request)? {
            return Ok(record);
        }

        let instance = self.find_instance(&request.instance)?;
        if request.request_id.is_internal() {
            return Err(StoreError::Conflict(
                "checkpoint requires an operator request identity".into(),
            ));
        }

        let tx = self.connection.write()?;
        if let Some(old) =
            receipts::get::<Receipt>(&tx, RequestKind::Checkpoint, request.request_id)?
        {
            return match old {
                Receipt::Create {
                    checkpoint,
                    instance: old_instance,
                    name,
                    ..
                } if old_instance == instance.id && name == request.name => find(&tx, checkpoint),
                _ => Err(StoreError::Conflict(
                    "request ID belongs to another checkpoint operation".into(),
                )),
            };
        }

        if records::exists(&tx, OPERATION_EXISTS, [request.request_id])? {
            return Err(StoreError::Conflict(
                "request ID belongs to an existing instance operation".into(),
            ));
        }

        validate_name(request.name.as_deref())?;
        check_source(&tx, &instance)?;
        if records::exists(&tx, CATALOG_BUSY, [])? {
            return Err(StoreError::Busy(
                "another checkpoint operation is still in progress",
            ));
        }

        request_in_transaction(
            &tx,
            instance.id,
            request.request_id,
            OperationKind::Stop,
            Origin::Operator,
        )?;
        let record = Checkpoint {
            last_error: None,
            id: Uuid::new_v4(),
            name: request.name.clone(),
            instance: instance.id,
            source_attempt: instance.attempt,
            create_request: request.request_id,
            state: State::Creating,
            manifest: None,
            restores: Vec::new(),
        };
        tx.execute(
            INSERT_CHECKPOINT,
            params![
                record.id.to_string(),
                record.name,
                record.instance,
                record.state.kind(),
                records::encode(&record)?
            ],
        )?;
        receipts::insert(
            &tx,
            RequestKind::Checkpoint,
            request.request_id,
            &Receipt::Create {
                selector: request.instance.clone(),
                checkpoint: record.id,
                instance: record.instance,
                name: record.name.clone(),
            },
        )?;
        tx.commit()?;
        Ok(record)
    }

    pub(crate) fn restore_checkpoint(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Checkpoint, StoreError> {
        let tx = self.connection.write()?;
        let mut record = mutation_target(&tx, target, request, MutationKind::Restore)?;
        if let Some(old) = receipts::get::<Receipt>(&tx, RequestKind::Checkpoint, request)? {
            return match old {
                Receipt::Restore { checkpoint, .. } if checkpoint == record.id => Ok(record),
                _ => Err(StoreError::Conflict(
                    "request ID belongs to another checkpoint operation".into(),
                )),
            };
        }

        if records::exists(&tx, OPERATION_EXISTS, [request])? {
            return Err(StoreError::Conflict(
                "request ID belongs to an existing instance operation".into(),
            ));
        }

        if !matches!(record.state, State::Ready) {
            return Err(StoreError::Conflict(
                "checkpoint is not ready for restore".into(),
            ));
        }

        if records::exists(&tx, CATALOG_BUSY, [])? {
            return Err(StoreError::Busy(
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
            return Err(StoreError::Conflict(
                "restore operation belongs to another instance".into(),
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

    pub(crate) fn remove_checkpoint(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Checkpoint, StoreError> {
        let tx = self.connection.write()?;
        let mut record = mutation_target(&tx, target, request, MutationKind::Remove)?;
        if let Some(old) = receipts::get::<Receipt>(&tx, RequestKind::Checkpoint, request)? {
            return match old {
                Receipt::Remove { checkpoint, .. } if checkpoint == record.id => Ok(record),
                _ => Err(StoreError::Conflict(
                    "request ID belongs to another checkpoint operation".into(),
                )),
            };
        }

        if record.state.busy() {
            return Err(StoreError::Conflict(
                "checkpoint operation still owns its files".into(),
            ));
        }

        if records::exists(&tx, CATALOG_BUSY, [])? {
            return Err(StoreError::Busy(
                "another checkpoint operation is still in progress",
            ));
        }

        if !matches!(record.state, State::Deleted) {
            record.state = State::Deleting;
            save(&tx, &record)?;
        }

        receipts::insert(
            &tx,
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

    pub(crate) fn observe_checkpoint(&mut self, record: &Checkpoint) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let old = find(&tx, record.id)?;
        if old.instance != record.instance
            || old.source_attempt != record.source_attempt
            || old.create_request != record.create_request
            || old.restores != record.restores
        {
            return Err(StoreError::Conflict(
                "checkpoint observation changed its accepted owner".into(),
            ));
        }

        save(&tx, record)?;
        if let State::Failed { error, .. } = &record.state {
            fail_operation(&tx, record.create_request, error.clone())?;
        }

        if let State::Failed {
            source_running: true,
            ..
        } = record.state
        {
            let mut instance = find_instance(&tx, record.instance)?;
            if instance.attempt == record.source_attempt
                && instance.desired == DesiredState::Stopped
            {
                instance.desired = DesiredState::Running;
                instance.restart.phase = if instance.spec.restart.is_never() {
                    Phase::Disabled
                } else {
                    Phase::Watching {
                        running_since: None,
                    }
                };
                put_instance(&tx, &instance)?;
            }
        }

        if let State::Restoring {
            attempt,
            request_id,
        } = old.state
            && matches!(record.state, State::Ready)
            && record.last_error.is_some()
        {
            let mut instance = find_instance(&tx, record.instance)?;
            if instance.attempt == attempt {
                instance.desired = DesiredState::Stopped;
                instance.restart.phase = Phase::Suspended;
                put_instance(&tx, &instance)?;
                fail_operation(
                    &tx,
                    request_id,
                    record.last_error.clone().unwrap_or_default(),
                )?;
            }
        }

        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        domain::{Instance, InstanceSpec, Runtime, restart::Policy},
        host::StateLayout,
        store::NewInstance,
    };

    fn running(store: &mut ControllerStore, name: &str) -> Result<Instance, StoreError> {
        let spec = InstanceSpec {
            isolation: Default::default(),
            runtime: Runtime::Firecracker,
            name: name.into(),
            image: "image".into(),
            argv: vec!["/app/session".into()],
            environment: Default::default(),
            process: Default::default(),
            resources: Default::default(),
            workspaces: Vec::new(),
            private_network: None,
            secret_environment: Default::default(),
            ledgers: Default::default(),
            children: None,
            restart: Policy::UnlessStopped,
            auto_remove: false,
            mounts: Vec::new(),
            egress: Default::default(),
            published_ports: Vec::new(),
        };
        let instance = store
            .create_instance(NewInstance::new(RequestId::new(), spec))?
            .instance;
        store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
            },
        )?;
        store.find_instance(instance.id)
    }

    fn complete_capture(
        store: &mut ControllerStore,
        mut record: Checkpoint,
    ) -> Result<Checkpoint, StoreError> {
        // This unit covers accepted lifecycle transactions. Native probes supply
        // the independent file and VMM evidence used by the runtime observer.
        record.state = State::Captured;
        store.observe_checkpoint(&record)?;
        store.observe_instance(
            record.instance,
            record.source_attempt,
            ObservedState::Stopped { outcome: None },
        )?;
        record.state = State::Ready;
        store.observe_checkpoint(&record)?;
        Ok(record)
    }

    #[test]
    fn test_checkpoint_receipts_survive_restart_and_deleted_name_reuse()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let path = root.path().controller_db();
        let mut store = ControllerStore::open(&path)?;
        let instance = running(&mut store, "session")?;
        let create = CreateRequest {
            request_id: RequestId::new(),
            instance: "session".into(),
            name: Some("parked".into()),
        };
        let first = store.create_checkpoint(&create)?;
        assert_eq!(store.create_checkpoint(&create)?.id, first.id);
        assert!(
            store
                .request_operation(instance.id, RequestId::new(), OperationKind::Start)
                .is_err()
        );
        let first = complete_capture(&mut store, first)?;
        let remove = RequestId::new();
        let mut removed = store.remove_checkpoint("parked", remove)?;
        removed.state = State::Deleted;
        store.observe_checkpoint(&removed)?;
        store.request_operation(instance.id, RequestId::new(), OperationKind::Start)?;
        let current = store.find_instance("session")?;
        store.observe_instance(
            current.id,
            current.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
            },
        )?;
        let second = store.create_checkpoint(&CreateRequest {
            request_id: RequestId::new(),
            ..create.clone()
        })?;
        assert_ne!(second.id, first.id);
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        assert_eq!(store.create_checkpoint(&create)?.id, first.id);
        assert_eq!(store.remove_checkpoint("parked", remove)?.id, first.id);
        assert_eq!(store.find_checkpoint("parked")?.id, second.id);
        assert!(
            store
                .restore_checkpoint("parked", create.request_id)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn test_restore_replay_allocates_once_and_failure_suppresses_cold_retry()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().controller_db())?;
        let instance = running(&mut store, "session")?;
        let created = store.create_checkpoint(&CreateRequest {
            request_id: RequestId::new(),
            instance: "session".into(),
            name: Some("parked".into()),
        })?;
        assert_eq!(
            store.find_instance("session")?.desired,
            DesiredState::Stopped
        );
        assert!(matches!(
            store.find_instance("session")?.restart.phase,
            Phase::Suspended
        ));
        complete_capture(&mut store, created)?;
        let request = RequestId::new();
        let mut record = store.restore_checkpoint("parked", request)?;
        let attempt = store.find_instance("session")?.attempt;
        store.restore_checkpoint("parked", request)?;
        assert_eq!(store.find_instance("session")?.attempt, attempt);
        assert_ne!(attempt, instance.attempt);
        record.state = State::Ready;
        record.last_error = Some("restore input became unavailable".into());
        store.observe_checkpoint(&record)?;
        let current = store.find_instance("session")?;
        assert_eq!(current.desired, DesiredState::Stopped);
        assert!(matches!(current.restart.phase, Phase::Suspended));
        assert!(matches!(
            store
                .get_operation_for_request(request, instance.id, OperationKind::Start)?
                .map(|operation| operation.state),
            Some(OperationState::Failed { .. })
        ));
        store.restore_checkpoint("parked", request)?;
        assert_eq!(store.find_instance("session")?.attempt, attempt);
        Ok(())
    }
}
