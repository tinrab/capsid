//! Checkpoint acceptance shares the instance lifecycle transaction and authority journal.

use super::{
    ControllerStore, Resource, StoreError, find_instance, request_in_transaction, workloads,
    workspaces,
};
use crate::{
    checkpoint::{CreateRequest, Record, State},
    domain::{
        AttemptId, DesiredState, InstanceId, ObservedState, Operation, OperationKind,
        OperationState, RequestId,
    },
    restart::{Origin, Phase},
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::Serialize;
use uuid::Uuid;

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

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch("CREATE TABLE IF NOT EXISTS checkpoints(id TEXT PRIMARY KEY,name TEXT UNIQUE,instance TEXT NOT NULL REFERENCES instances(id),record TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS checkpoints_instance ON checkpoints(instance);")?;
    Ok(())
}

fn lookup(connection: &Connection, target: &str) -> Result<Record, StoreError> {
    let value: Option<String> = connection
        .query_row(
            "SELECT record FROM checkpoints WHERE id=?1 OR name=?1",
            [target],
            |row| row.get(0),
        )
        .optional()?;
    serde_json::from_str(&value.ok_or_else(|| StoreError::not_found(Resource::Checkpoint, target))?)
        .map_err(StoreError::from)
}
fn receipt(connection: &Connection, request: RequestId) -> Result<Option<Receipt>, StoreError> {
    connection
        .query_row(
            "SELECT record FROM requests WHERE kind='checkpoint' AND request=?1",
            [request.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|text| serde_json::from_str(&text).map_err(StoreError::from))
        .transpose()
}
fn save(connection: &Connection, record: &Record) -> Result<(), StoreError> {
    let name = if matches!(record.state, State::Deleted) {
        None
    } else {
        record.name.as_deref()
    };
    connection.execute(
        "UPDATE checkpoints SET record=?1,name=?3 WHERE id=?2",
        params![serde_json::to_string(record)?, record.id.to_string(), name],
    )?;
    Ok(())
}

fn catalog_busy(connection: &Connection) -> Result<bool, StoreError> {
    Ok(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM checkpoints WHERE
        json_extract(record,'$.state.kind') IN
        ('creating','captured','restoring','deleting'))",
        [],
        |row| row.get(0),
    )?)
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
) -> Result<Record, StoreError> {
    match (kind, receipt(connection, request)?) {
        (_, None) => lookup(connection, target),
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
        ) if target == selector || target == checkpoint.to_string() => {
            lookup(connection, &checkpoint.to_string())
        }
        _ => Err(StoreError::Conflict(
            "request ID belongs to another checkpoint operation or target".into(),
        )),
    }
}
fn save_receipt(
    connection: &Connection,
    request: RequestId,
    receipt: &Receipt,
) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO requests(kind,request,record) VALUES('checkpoint',?1,?2)",
        params![request.to_string(), serde_json::to_string(receipt)?],
    )?;
    Ok(())
}
pub(super) fn pins_instance(
    connection: &Connection,
    instance: InstanceId,
) -> Result<bool, StoreError> {
    Ok(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM checkpoints WHERE instance=?1 AND
        json_extract(record,'$.state.kind') <> 'deleted')",
        [instance.to_string()],
        |row| row.get(0),
    )?)
}

pub(super) fn operation_busy(
    connection: &Connection,
    instance: InstanceId,
) -> Result<bool, StoreError> {
    Ok(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM checkpoints WHERE instance=?1 AND
        json_extract(record,'$.state.kind') IN
        ('creating','captured','restoring','deleting'))",
        [instance.to_string()],
        |row| row.get(0),
    )?)
}

impl ControllerStore {
    pub(crate) fn checkpoint_restore_target(
        &self,
        target: &str,
        request: RequestId,
    ) -> Result<Record, StoreError> {
        mutation_target(&self.connection, target, request, MutationKind::Restore)
    }
    pub(crate) fn checkpoint_remove_target(
        &self,
        target: &str,
        request: RequestId,
    ) -> Result<Record, StoreError> {
        mutation_target(&self.connection, target, request, MutationKind::Remove)
    }
    pub(crate) fn checkpoint_create_replay(
        &self,
        request: &CreateRequest,
    ) -> Result<Option<Record>, StoreError> {
        match receipt(&self.connection, request.request_id)? {
            None => Ok(None),
            Some(Receipt::Create {
                checkpoint,
                selector,
                name,
                ..
            }) if selector == request.instance && name == request.name => {
                lookup(&self.connection, &checkpoint.to_string()).map(Some)
            }
            _ => Err(StoreError::Conflict(
                "request ID belongs to another checkpoint operation".into(),
            )),
        }
    }
    /// List retained checkpoint records, including deletion receipts.
    pub fn checkpoints(&self) -> Result<Vec<Record>, StoreError> {
        self.connection
            .prepare("SELECT record FROM checkpoints ORDER BY rowid")?
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str(&row?)?))
            .collect()
    }
    /// Resolve a checkpoint by its immutable identity or operator-selected name.
    pub fn checkpoint(&self, target: &str) -> Result<Record, StoreError> {
        lookup(&self.connection, target)
    }
    /// Report instance operations whose checkpoint transition has not finished.
    pub fn checkpoint_busy(&self, instance: InstanceId) -> Result<bool, StoreError> {
        operation_busy(&self.connection, instance)
    }
    /// Retained source metadata is needed for verification and recovery.
    pub(crate) fn checkpoint_pins_attempt(&self, attempt: AttemptId) -> Result<bool, StoreError> {
        Ok(self.checkpoints()?.iter().any(|record| {
            record.source_attempt == attempt && !matches!(record.state, State::Deleted)
        }))
    }
    /// Return an accepted restore source for exactly one current attempt.
    pub(crate) fn checkpoint_restore(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
    ) -> Result<Option<crate::checkpoint::restore::Intent>, StoreError> {
        Ok(self
            .checkpoints()?
            .into_iter()
            .find(|record| record.instance == instance && record.restores.contains(&attempt))
            .map(|record| crate::checkpoint::restore::Intent {
                checkpoint: record.id,
                source_attempt: record.source_attempt,
            }))
    }
    /// Atomically accept capture and stopped desired state, disabling automatic restart.
    pub fn create_checkpoint(&mut self, request: &CreateRequest) -> Result<Record, StoreError> {
        if let Some(record) = self.checkpoint_create_replay(request)? {
            return Ok(record);
        }
        let instance = self.get(&request.instance)?;
        if request.request_id.is_internal() {
            return Err(StoreError::Conflict(
                "checkpoint requires an operator request identity".into(),
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = receipt(&tx, request.request_id)? {
            return match old {
                Receipt::Create {
                    checkpoint,
                    instance: old_instance,
                    name,
                    ..
                } if old_instance == instance.id && name == request.name => {
                    lookup(&tx, &checkpoint.to_string())
                }
                _ => Err(StoreError::Conflict(
                    "request ID belongs to another checkpoint operation".into(),
                )),
            };
        }
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM operations WHERE request=?1)",
            [request.request_id.to_string()],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(StoreError::Conflict(
                "request ID belongs to an existing instance operation".into(),
            ));
        }
        if request.name.as_ref().is_some_and(|name| {
            name.is_empty()
                || name.len() > 63
                || Uuid::parse_str(name).is_ok()
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
        }) {
            return Err(StoreError::Conflict(
                "checkpoint name must contain 1..63 letters, digits, underscores, or hyphens"
                    .into(),
            ));
        }
        if instance.worker.is_some()
            || workloads::owner(&tx, instance.id)?.is_some()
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
        if workspaces::protects_instance(&tx, instance.id)? {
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
        if catalog_busy(&tx)? {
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
        let record = Record {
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
            "INSERT INTO checkpoints VALUES(?1,?2,?3,?4)",
            params![
                record.id.to_string(),
                record.name,
                record.instance.to_string(),
                serde_json::to_string(&record)?
            ],
        )?;
        save_receipt(
            &tx,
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
    /// Atomically allocate one restore attempt after the caller proves termination and admission.
    pub(crate) fn restore_checkpoint(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Record, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut record = mutation_target(&tx, target, request, MutationKind::Restore)?;
        if let Some(old) = receipt(&tx, request)? {
            return match old {
                Receipt::Restore { checkpoint, .. } if checkpoint == record.id => Ok(record),
                _ => Err(StoreError::Conflict(
                    "request ID belongs to another checkpoint operation".into(),
                )),
            };
        }
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM operations WHERE request=?1)",
            [request.to_string()],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(StoreError::Conflict(
                "request ID belongs to an existing instance operation".into(),
            ));
        }
        if !matches!(record.state, State::Ready) {
            return Err(StoreError::Conflict(
                "checkpoint is not ready for restore".into(),
            ));
        }
        if catalog_busy(&tx)? {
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
        save_receipt(
            &tx,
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
    /// Accept deletion after the caller proves that no VMM still needs its files.
    pub(crate) fn remove_checkpoint(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Record, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut record = mutation_target(&tx, target, request, MutationKind::Remove)?;
        if let Some(old) = receipt(&tx, request)? {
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
        if catalog_busy(&tx)? {
            return Err(StoreError::Busy(
                "another checkpoint operation is still in progress",
            ));
        }
        if !matches!(record.state, State::Deleted) {
            record.state = State::Deleting;
            save(&tx, &record)?;
        }
        save_receipt(
            &tx,
            request,
            &Receipt::Remove {
                selector: target.into(),
                checkpoint: record.id,
            },
        )?;
        tx.commit()?;
        Ok(record)
    }
    /// Publish an owner-checked checkpoint observation from the control-state actor.
    pub(crate) fn observe_checkpoint(&mut self, record: &Record) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old = lookup(&tx, &record.id.to_string())?;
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
            let value: String = tx.query_row(
                "SELECT record FROM operations WHERE request=?1",
                [record.create_request.to_string()],
                |row| row.get(0),
            )?;
            let mut operation: Operation = serde_json::from_str(&value)?;
            operation.state = OperationState::Failed {
                code: None,
                reason: error.clone(),
            };
            tx.execute(
                "UPDATE operations SET record=?1 WHERE id=?2",
                params![serde_json::to_string(&operation)?, operation.id.to_string()],
            )?;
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
                tx.execute(
                    "UPDATE instances SET record=?1 WHERE id=?2",
                    params![serde_json::to_string(&instance)?, instance.id.to_string()],
                )?;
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
                tx.execute(
                    "UPDATE instances SET record=?1 WHERE id=?2",
                    params![serde_json::to_string(&instance)?, instance.id.to_string()],
                )?;
                let value: String = tx.query_row(
                    "SELECT record FROM operations WHERE request=?1",
                    [request_id.to_string()],
                    |row| row.get(0),
                )?;
                let mut operation: Operation = serde_json::from_str(&value)?;
                operation.state = OperationState::Failed {
                    code: None,
                    reason: record.last_error.clone().unwrap_or_default(),
                };
                tx.execute(
                    "UPDATE operations SET record=?1 WHERE id=?2",
                    params![serde_json::to_string(&operation)?, operation.id.to_string()],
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
    use crate::domain::Runtime;
    use crate::restart::Policy;
    use crate::store::Instance;
    use crate::store::InstanceSpec;

    fn running(store: &mut ControllerStore, name: &str) -> Result<Instance, StoreError> {
        let spec = InstanceSpec {
            isolation: Default::default(),
            runtime: Runtime::Firecracker,
            name: name.into(),
            image: "image".into(),
            argv: vec!["/app/session".into()],
            env: Default::default(),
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
        let instance = store.create(RequestId::new(), spec)?.instance;
        store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
            },
        )?;
        store.get(&instance.id.to_string())
    }
    fn complete_capture(
        store: &mut ControllerStore,
        mut record: Record,
    ) -> Result<Record, StoreError> {
        // This unit covers accepted lifecycle transactions. Native probes supply
        // the independent file and VMM evidence used by the runtime observer.
        record.state = State::Captured;
        store.observe_checkpoint(&record)?;
        store.observe(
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
        let path = root.path().join("controller.db");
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
                .request(instance.id, RequestId::new(), OperationKind::Start)
                .is_err()
        );
        let first = complete_capture(&mut store, first)?;
        let remove = RequestId::new();
        let mut removed = store.remove_checkpoint("parked", remove)?;
        removed.state = State::Deleted;
        store.observe_checkpoint(&removed)?;
        store.request(instance.id, RequestId::new(), OperationKind::Start)?;
        let current = store.get("session")?;
        store.observe(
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
        assert_eq!(store.checkpoint("parked")?.id, second.id);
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
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let instance = running(&mut store, "session")?;
        let created = store.create_checkpoint(&CreateRequest {
            request_id: RequestId::new(),
            instance: "session".into(),
            name: Some("parked".into()),
        })?;
        assert_eq!(store.get("session")?.desired, DesiredState::Stopped);
        assert!(matches!(
            store.get("session")?.restart.phase,
            Phase::Suspended
        ));
        complete_capture(&mut store, created)?;
        let request = RequestId::new();
        let mut record = store.restore_checkpoint("parked", request)?;
        let attempt = store.get("session")?.attempt;
        store.restore_checkpoint("parked", request)?;
        assert_eq!(store.get("session")?.attempt, attempt);
        assert_ne!(attempt, instance.attempt);
        record.state = State::Ready;
        record.last_error = Some("restore input became unavailable".into());
        store.observe_checkpoint(&record)?;
        let current = store.get("session")?;
        assert_eq!(current.desired, DesiredState::Stopped);
        assert!(matches!(current.restart.phase, Phase::Suspended));
        assert!(matches!(
            store
                .operation_for_request(request, instance.id, OperationKind::Start)?
                .map(|operation| operation.state),
            Some(OperationState::Failed { .. })
        ));
        store.restore_checkpoint("parked", request)?;
        assert_eq!(store.get("session")?.attempt, attempt);
        Ok(())
    }
}
