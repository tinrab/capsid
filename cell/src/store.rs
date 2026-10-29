//! Local durable intent, operation deduplication, and the separate worker journal.

use std::{path::Path, time::Duration};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use thiserror::Error;

use crate::domain::{
    Attempt, AttemptId, DesiredState, Instance, InstanceId, InstanceSpec, NamedCreation,
    ObservedState, Operation, OperationId, OperationKind, OperationState, RequestId, RunIntent,
    RunSource, RunSpec, RunStage, RunState, StartupStage, VolumeId, WorkerRecord,
};
use crate::volume::{Mount, MountRequest, Volume, VolumeSpec, VolumeState};

mod controller_volumes;
mod migrations;
mod pools;
mod private_network;
mod runs;
mod workspaces;
use migrations::migrate_controller;
mod journal;
pub use journal::WorkerJournal;

mod agent;
mod authority;
mod dispatch;
pub(crate) use authority::check_recovery_projection;
pub(crate) use dispatch::recovery_ownership;
mod autoscale;
mod autoscale_queue;
mod checkpoints;
mod egress;
mod execution;
pub(crate) mod job_groups;
mod jobs;
mod management;
mod templates;
pub use management::Lease as ManagementLease;
pub(crate) use management::reservations as management_reservations;
pub(crate) mod drain;
pub(crate) mod failure;
mod node;
pub(crate) mod volumes;
pub(crate) use node::{check_enrollment_state, check_worker_cluster, cluster_worker};
#[cfg(test)]
mod remote_history_tests;
mod remote_logs;
mod restarts;
mod retention;
#[cfg(target_os = "linux")]
mod secrets;
mod workload_sources;
pub(crate) mod workloads;

/// Failure to persist state or apply a conflicting operator request.
#[derive(Debug, Error)]
pub enum StoreError {
    /// No retained filesystem template has this identity or current name.
    #[error("template not found: {0}")]
    TemplateNotFound(String),
    /// Recovery snapshots or journal publication failed on the host filesystem.
    #[error("state filesystem: {0}")]
    Io(#[from] std::io::Error),
    /// Accepted history cannot safely be reconciled with the controller state.
    #[error("controller recovery authority: {0}")]
    Authority(String),
    /// SQLite persistence failed.
    #[error("state database: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// A stored record could not be decoded or a new record encoded.
    #[error("state record: {0}")]
    Json(#[from] serde_json::Error),
    /// The requested resource does not exist.
    #[error("instance not found: {0}")]
    NotFound(String),
    /// No named or immutable volume has this selector.
    #[error("volume not found: {0}")]
    VolumeNotFound(String),
    /// No retained checkpoint has this name or identity.
    #[error("checkpoint not found: {0}")]
    CheckpointNotFound(String),
    /// No workspace or attachment has this immutable identity or reserved name.
    #[error("workspace not found: {0}")]
    WorkspaceNotFound(String),
    /// No retained pre-instance run request has this identity.
    #[error("run request not found: {0}")]
    RunNotFound(String),
    /// No declarative workload has this name or identity.
    #[error("workload not found: {0}")]
    WorkloadNotFound(String),
    /// Admission can be retried after existing work releases capacity.
    #[error("{0}")]
    Busy(&'static str),
    /// An execution's cumulative or concurrent allowance has been exhausted.
    #[error("{0}")]
    QuotaExceeded(&'static str),
    /// The request conflicts with durable state or a previous use of its ID.
    #[error("{0}")]
    Conflict(String),
}

pub(crate) fn open(path: &Path) -> Result<Connection, StoreError> {
    open_version(path, 1)
}

pub(crate) fn open_version(path: &Path, maximum: u32) -> Result<Connection, StoreError> {
    let connection = Connection::open(path)?;
    connection.busy_timeout(Duration::from_secs(5))?;
    connection.pragma_update(None, "journal_mode", "WAL")?;
    connection.pragma_update(None, "synchronous", "FULL")?;
    connection.pragma_update(None, "foreign_keys", true)?;
    let version: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version > maximum {
        return Err(StoreError::Conflict(format!(
            "unsupported database schema {version}"
        )));
    }
    Ok(connection)
}

/// Controller schema 58 makes replacement of unreachable services explicit.
/// It retains classified startup failures and job results.
/// It retains typed startup waiting diagnostics.
/// It retains job preparation separately from execution budgets.
/// It indexes bounded network-operation inspection.
/// It fences grant issuance after confirmed attempt termination.
/// It retains immutable broker routes and their managed-secret selections.
/// It retains workspace intent, quota identities, grants, and cleanup receipts.
/// It retains job-group queues, admission ownership, and replay receipts.
/// It retains private network identities, service addresses, and mutation receipts.
/// It retains encrypted secret revisions and replay receipts.
/// It retains worker-loss incidents and uncertain job markers.
/// It retains node drain policies, receipts, and rollout ownership.
/// It retains immutable worker ownership for named volumes.
/// It retains cluster services with direct ingress publications.
/// It retains the registry-3 credential recovery fence.
/// It retains durable management-guest grants.
/// It retains the offline-recovery fence and formatter-aware disk ownership.
pub const CONTROLLER_SCHEMA_VERSION: u32 = 58;
/// Node journal 31 retains classified startup failures.
/// It retains typed startup waiting diagnostics.
/// It fences immutable restricted-network selections from older workers.
/// It retains explicit filesystem features for named-volume provisioning.
/// It retains controller-owned group identity for resource accounting.
/// It fences supervisor-owned private network helpers and cleanup.
/// It retains managed environment handoff semantics.
/// It retains the enrolled worker or proxy role independently of credentials.
/// It retains accepted volume catalogues and removal tombstones.
/// It fences executables that could discard helper launch ownership.
/// It retains formatter, completion, disk, and volume cleanup proof.
pub const WORKER_SCHEMA_VERSION: u32 = 31;
const WORKER_AUTHORITY_BINDING_VERSION: u32 = 10;

/// Identity of independently retained accepted controller history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AuthorityEpoch(uuid::Uuid);

impl AuthorityEpoch {
    fn from_record(value: &str) -> Result<Self, StoreError> {
        uuid::Uuid::parse_str(value)
            .map(Self)
            .map_err(|_| StoreError::Authority("invalid controller authority epoch".to_owned()))
    }
}

fn worker_authority(connection: &Connection) -> Result<Option<AuthorityEpoch>, StoreError> {
    let version: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version > WORKER_SCHEMA_VERSION {
        return Err(StoreError::Conflict(format!(
            "unsupported worker database schema {version}"
        )));
    }
    let exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='controller_authority')",
        [], |row|row.get(0),
    )?;
    if !exists {
        if version >= WORKER_AUTHORITY_BINDING_VERSION {
            return Err(StoreError::Authority(
                "worker authority binding is missing".to_owned(),
            ));
        }
        return Ok(None);
    }
    let value = connection
        .query_row(
            "SELECT epoch FROM controller_authority WHERE id=1",
            [],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?;
    match value {
        Some(value) => value
            .map(|value| AuthorityEpoch::from_record(&value))
            .transpose(),
        None if version >= WORKER_AUTHORITY_BINDING_VERSION => Err(StoreError::Authority(
            "worker authority binding is missing".to_owned(),
        )),
        None => Ok(None),
    }
}

/// Check independent worker ownership before opening or migrating controller state.
pub(crate) fn check_controller_binding(root: &Path) -> Result<(), StoreError> {
    let path = root.join("worker.db");
    match std::fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
        Ok(metadata) if !metadata.file_type().is_file() => {
            return Err(StoreError::Authority(
                "worker journal is not a regular file".to_owned(),
            ));
        }
        Ok(_) => {}
    }
    let connection = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    node::read_identity(&connection)?;
    node::read_cluster(&connection)?;
    node::read_role(&connection)?;
    agent::read(&connection)?;
    execution::read(&connection)?;
    management::check_worker_tables(&connection)?;
    if let Some(epoch) = worker_authority(&connection)? {
        authority::check_bound_epoch(&root.join("controller.db"), &epoch)?;
    }
    Ok(())
}

/// Single-writer controller state. VM execution does not depend on this connection.
pub struct ControllerStore {
    connection: authority::Connection,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum VolumeRequest {
    Create {
        spec: VolumeSpec,
        volume: VolumeId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worker: Option<crate::domain::NodeId>,
    },
    Remove {
        volume: VolumeId,
        target: String,
    },
}

pub(crate) fn find_volume(connection: &Connection, target: &str) -> Result<Volume, StoreError> {
    let query = if target.parse::<VolumeId>().is_ok() {
        "SELECT record FROM volumes WHERE id=?1"
    } else {
        "SELECT record FROM volumes WHERE name=?1"
    };
    let record = connection
        .query_row(query, [target], |row| row.get::<_, String>(0))
        .optional()?;
    record
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()?
        .ok_or_else(|| StoreError::VolumeNotFound(target.to_owned()))
}

fn resolve_mounts(
    connection: &Connection,
    mounts: &[MountRequest],
) -> Result<Vec<Mount>, StoreError> {
    MountRequest::validate_all(mounts).map_err(|error| StoreError::Conflict(error.to_string()))?;
    let mut selected = Vec::<Mount>::new();
    for mount in mounts {
        let volume = find_volume(connection, &mount.volume)?;
        if volume.state != VolumeState::Ready {
            return Err(StoreError::Conflict(format!(
                "volume {} is not ready",
                volume.spec.name
            )));
        }
        if selected.iter().any(|old| old.volume == volume.id) {
            return Err(StoreError::Conflict(
                "a volume cannot be attached twice, including through name and ID aliases".into(),
            ));
        }
        selected.push(Mount {
            volume: volume.id,
            target: mount.target.clone(),
            read_only: mount.read_only,
        });
    }
    Ok(selected)
}

fn validate_mounts(
    connection: &Connection,
    mounts: &[Mount],
    worker: Option<crate::domain::NodeId>,
) -> Result<(), StoreError> {
    let requests: Vec<_> = mounts
        .iter()
        .map(|mount| MountRequest {
            volume: mount.volume.to_string(),
            target: mount.target.clone(),
            read_only: mount.read_only,
        })
        .collect();
    resolve_mounts(connection, &requests)?;
    for mount in mounts {
        let volume = find_volume(connection, &mount.volume.to_string())?;
        if volume.worker != worker {
            return Err(StoreError::Conflict(
                "volume storage belongs to a different node than the selected execution target"
                    .into(),
            ));
        }
    }
    Ok(())
}

/// Creation result keeps its original operation identity after later mutations.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct Creation {
    /// Current instance record, which may have changed since the initial request.
    pub instance: Instance,
    /// The original create operation, rather than a later stop or remove operation.
    pub operation: Operation,
}

enum CreationLookup<'a> {
    Resolved(&'a InstanceSpec),
    Named(&'a RunSpec),
}

fn find_creation(
    connection: &Connection,
    request: RequestId,
    input: CreationLookup<'_>,
) -> Result<Option<Creation>, StoreError> {
    if let Some(intent) = find_intent(connection, request)? {
        let matches = match &input {
            CreationLookup::Named(run) => *run == &intent.run,
            CreationLookup::Resolved(_) => false,
        };
        if !matches {
            return Err(StoreError::Conflict(
                "request ID was already used with different creation input".to_owned(),
            ));
        }
    }
    let old = connection
        .query_row(
            "SELECT record FROM instances WHERE creation_request=?1",
            [request.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    let Some(old) = old else {
        return Ok(None);
    };
    let old: Instance = serde_json::from_str(&old)?;
    let matches = match (&old.creation_input, input) {
        (None, CreationLookup::Resolved(spec)) => &old.spec == spec,
        (Some(original), CreationLookup::Named(input)) => &original.run == input,
        (None, CreationLookup::Named(_)) | (Some(_), CreationLookup::Resolved(_)) => false,
    };
    if !matches {
        return Err(StoreError::Conflict(
            "request ID was already used with different creation input".to_owned(),
        ));
    }
    let operation = connection.query_row(
        "SELECT record FROM operations WHERE request=?1",
        [request.to_string()],
        |row| row.get::<_, String>(0),
    )?;
    Ok(Some(Creation {
        instance: old,
        operation: serde_json::from_str(&operation)?,
    }))
}

fn find_intent(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<RunIntent>, StoreError> {
    connection
        .query_row(
            "SELECT record FROM run_intents WHERE request=?1",
            [request.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

fn find_instance(connection: &Connection, id: InstanceId) -> Result<Instance, StoreError> {
    let record: String = connection
        .query_row(
            "SELECT record FROM instances WHERE id=?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| StoreError::NotFound(id.to_string()))?;
    Ok(serde_json::from_str(&record)?)
}

fn save_intent(connection: &Connection, intent: &RunIntent) -> Result<(), StoreError> {
    let name = matches!(intent.state, RunState::Pending { .. }).then_some(&intent.run.name);
    connection.execute(
        "UPDATE run_intents SET name=?1,record=?2 WHERE request=?3",
        params![
            name,
            serde_json::to_string(intent)?,
            intent.request_id.to_string()
        ],
    )?;
    Ok(())
}

impl ControllerStore {
    pub(crate) fn authority_epoch(&self) -> Result<AuthorityEpoch, StoreError> {
        self.connection.epoch()
    }
    /// Open or initialize local state. The parent directory must already exist.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let connection = open_version(path, CONTROLLER_SCHEMA_VERSION)?;
        let connection = authority::Connection::open(connection, path)?;
        Ok(Self { connection })
    }

    /// Reserve an upload's immutable target and input before guest side effects.
    /// Guest receipts retain publication outcomes; this binding also protects
    /// the caller from a later instance reusing the original name.
    pub(crate) fn bind_copy(
        &mut self,
        request: RequestId,
        instance: InstanceId,
        action: &cell_protocol::copy::Action,
    ) -> Result<(), StoreError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        bind_copy_in(&transaction, request, instance, action)?;
        transaction.commit()?;
        Ok(())
    }

    /// Resolve a stable ID or a currently reserved name, including pending deletion.
    pub fn get(&self, target: &str) -> Result<Instance, StoreError> {
        let record = self
            .connection
            .query_row(
                "SELECT record FROM instances WHERE id=?1 OR name=?1",
                [target],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        record
            .map(|r| serde_json::from_str(&r).map_err(StoreError::from))
            .transpose()?
            .ok_or_else(|| StoreError::NotFound(target.to_owned()))
    }

    /// Return all retained instances; removed tombstones remain outside normal listings.
    pub fn list(&self) -> Result<Vec<Instance>, StoreError> {
        let mut statement = self
            .connection
            .prepare("SELECT record FROM instances WHERE name IS NOT NULL ORDER BY name")?;
        let records = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        records
            .into_iter()
            .map(|r| serde_json::from_str(&r).map_err(StoreError::from))
            .collect()
    }

    /// Read an asynchronous operation after a connection loss.
    pub fn operation(&self, id: OperationId) -> Result<Operation, StoreError> {
        let record = self
            .connection
            .query_row(
                "SELECT record FROM operations WHERE id=?1",
                [id.to_string()],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        record
            .map(|r| serde_json::from_str(&r).map_err(StoreError::from))
            .transpose()?
            .ok_or_else(|| StoreError::NotFound(id.to_string()))
    }

    /// Resolve a retry before validating the instance's current lifecycle state.
    pub(crate) fn operation_for_request(
        &self,
        request: RequestId,
        instance: InstanceId,
        action: OperationKind,
    ) -> Result<Option<Operation>, StoreError> {
        if request.is_internal() {
            return Err(StoreError::Conflict(
                "request ID belongs to an automatic restart operation".into(),
            ));
        }
        let record = self
            .connection
            .query_row(
                "SELECT record FROM operations WHERE request=?1",
                [request.to_string()],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        record
            .map(|record| {
                let operation: Operation = serde_json::from_str(&record)?;
                if operation.instance != instance || operation.action != action {
                    return Err(StoreError::Conflict(
                        "request ID was already used for another action or instance".into(),
                    ));
                }
                if !operation.source.is_operator() {
                    return Err(StoreError::Conflict(
                        "request ID belongs to an automatic restart operation".into(),
                    ));
                }
                Ok(operation)
            })
            .transpose()
    }

    /// List final historical outcomes followed by the current application attempt.
    pub fn attempts(&self, target: &str) -> Result<Vec<Attempt>, StoreError> {
        let instance = self.get(target)?;
        if let Some(completion) = instance.completion {
            return Ok(vec![completion.attempt]);
        }
        if matches!(instance.observed, ObservedState::Removed) {
            return Err(StoreError::NotFound(
                "instance data has been removed".into(),
            ));
        }
        self.execution_attempts(instance.id)
    }

    /// Complete accepted execution graph, independently of the CLI completion view.
    pub(crate) fn execution_attempts(&self, id: InstanceId) -> Result<Vec<Attempt>, StoreError> {
        let instance = self.get(&id.to_string())?;
        let mut statement = self
            .connection
            .prepare("SELECT record FROM attempt_history WHERE instance=?1 ORDER BY rowid")?;
        let records = statement
            .query_map([instance.id.to_string()], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut history = records
            .into_iter()
            .map(|record| serde_json::from_str(&record))
            .collect::<Result<Vec<_>, _>>()?;
        history.push(Attempt {
            id: instance.attempt,
            instance: instance.id,
            observed: instance.observed,
        });
        Ok(history)
    }

    /// Select an attempt only through its owning instance, never through a host path.
    pub fn attempt(&self, target: &str, attempt: AttemptId) -> Result<Attempt, StoreError> {
        self.attempts(target)?
            .into_iter()
            .find(|record| record.id == attempt)
            .ok_or_else(|| {
                StoreError::NotFound(format!(
                    "attempt {attempt} does not belong to instance {target} or is not retained"
                ))
            })
    }

    /// Persist lifecycle intent before signaling, launch, or cleanup. Start callers
    /// confirm worker termination and disk retention before invoking this method.
    pub fn request(
        &mut self,
        id: InstanceId,
        request: RequestId,
        action: OperationKind,
    ) -> Result<Operation, StoreError> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let operation = request_in_transaction(
            &transaction,
            id,
            request,
            action,
            crate::restart::Origin::Operator,
        )?;
        transaction.commit()?;
        Ok(operation)
    }

    /// Save final output and automatic removal intent in one transaction. The
    /// worker separately proves actual supervisor and VMM termination first.
    pub(crate) fn begin_auto_remove(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &crate::logs::RetainedLog,
        serial: &crate::logs::RetainedLog,
    ) -> Result<bool, StoreError> {
        let mut instance = self.get(&id.to_string())?;
        if instance.attempt != attempt
            || !instance.spec.auto_remove
            || instance.desired == DesiredState::Absent
            || instance.completion.is_some()
            || !matches!(
                instance.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            )
        {
            return Ok(false);
        }
        for log in [application, serial] {
            log.validate()
                .map_err(|error| StoreError::Conflict(error.to_string()))?;
        }
        instance.completion = Some(crate::domain::Completion {
            attempt: Attempt {
                id: attempt,
                instance: id,
                observed: instance.observed.clone(),
            },
            application_end: application.end,
            serial_end: serial.end,
        });
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute(
            "INSERT INTO completion_logs (instance, application, serial) VALUES (?1, ?2, ?3)",
            params![id.to_string(), &application.bytes, &serial.bytes],
        )?;
        transaction.execute("DELETE FROM completion_logs WHERE rowid NOT IN (SELECT rowid FROM completion_logs ORDER BY rowid DESC LIMIT ?1)",
            [crate::logs::COMPLETION_RETENTION as i64])?;
        transaction.execute(
            "UPDATE instances SET record=?1 WHERE id=?2",
            params![serde_json::to_string(&instance)?, id.to_string()],
        )?;
        request_in_transaction(
            &transaction,
            id,
            RequestId::new(),
            OperationKind::Remove,
            crate::restart::Origin::Operator,
        )?;
        transaction.commit()?;
        Ok(true)
    }

    /// Preserve bounded output before a service-owned instance is removed.
    pub(crate) fn capture_service_completion(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &crate::logs::RetainedLog,
        serial: &crate::logs::RetainedLog,
    ) -> Result<(), StoreError> {
        let mut instance = self.get(&id.to_string())?;
        if instance.attempt != attempt || instance.completion.is_some() {
            return Ok(());
        }
        for log in [application, serial] {
            log.validate()
                .map_err(|error| StoreError::Conflict(error.to_string()))?;
        }
        instance.completion = Some(crate::domain::Completion {
            attempt: Attempt {
                id: attempt,
                instance: id,
                observed: instance.observed.clone(),
            },
            application_end: application.end,
            serial_end: serial.end,
        });
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO completion_logs(instance,application,serial) VALUES(?1,?2,?3)",
            params![id.to_string(), &application.bytes, &serial.bytes],
        )?;
        tx.execute("DELETE FROM completion_logs WHERE rowid NOT IN (SELECT rowid FROM completion_logs ORDER BY rowid DESC LIMIT ?1)",[crate::logs::COMPLETION_RETENTION as i64])?;
        tx.execute(
            "UPDATE instances SET record=?1 WHERE id=?2",
            params![serde_json::to_string(&instance)?, id.to_string()],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Recover a bounded completion tail. Evicted tails retain their original
    /// end offset, so readers see truncation without losing the actual outcome.
    pub(crate) fn completion_log(
        &self,
        id: InstanceId,
        serial: bool,
    ) -> Result<Option<crate::logs::RetainedLog>, StoreError> {
        let instance = self.get(&id.to_string())?;
        let Some(completion) = instance.completion else {
            return Ok(None);
        };
        let end = if serial {
            completion.serial_end
        } else {
            completion.application_end
        };
        let query = if serial {
            "SELECT serial FROM completion_logs WHERE instance=?1"
        } else {
            "SELECT application FROM completion_logs WHERE instance=?1"
        };
        let bytes = self
            .connection
            .query_row(query, [id.to_string()], |row| row.get::<_, Vec<u8>>(0))
            .optional()?
            .unwrap_or_default();
        let start = end
            .checked_sub(bytes.len() as u64)
            .ok_or_else(|| StoreError::Conflict("invalid completion log offsets".into()))?;
        let log = crate::logs::RetainedLog { start, end, bytes };
        log.validate()
            .map_err(|error| StoreError::Conflict(error.to_string()))?;
        Ok(Some(log))
    }

    /// Accept an observation only for the current attempt; reject stale resurrection.
    pub fn observe(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        observed: ObservedState,
    ) -> Result<bool, StoreError> {
        let mut instance = self.get(&id.to_string())?;
        if !crate::domain::accepts_observation(&instance, attempt, &observed) {
            return Ok(false);
        }
        let observation = observed.clone();
        if matches!(
            observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        ) {
            instance.desired = DesiredState::Stopped;
        }
        instance.observed = observed;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if observation == ObservedState::Removed {
            transaction.execute(
                "DELETE FROM attempt_history WHERE instance=?1",
                [id.to_string()],
            )?;
        }
        transaction.execute(
            "UPDATE instances SET name=?1, record=?2 WHERE id=?3",
            params![
                if instance.observed == ObservedState::Removed {
                    None
                } else {
                    Some(&instance.spec.name)
                },
                serde_json::to_string(&instance)?,
                id.to_string()
            ],
        )?;
        let records = {
            let mut statement = transaction.prepare("SELECT record FROM operations WHERE json_extract(record, '$.instance')=?1 AND json_extract(record, '$.state.kind')='pending'")?;
            statement
                .query_map([id.to_string()], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?
        };
        for record in records {
            let mut operation: Operation = serde_json::from_str(&record)?;
            if operation
                .attempt
                .is_some_and(|selected| selected != attempt)
            {
                continue;
            }
            let state = match (&operation.action, &observation) {
                (
                    OperationKind::Create | OperationKind::Start,
                    ObservedState::Failed { reason, code, .. },
                ) => Some(OperationState::Failed {
                    code: *code,
                    reason: reason.clone(),
                }),
                (
                    OperationKind::Create | OperationKind::Start,
                    ObservedState::Stopped { outcome: None },
                ) => Some(OperationState::Failed {
                    code: None,
                    reason: "execution stopped before application launch could be confirmed"
                        .to_owned(),
                }),
                (
                    OperationKind::Create | OperationKind::Start,
                    ObservedState::Running { .. } | ObservedState::Stopped { outcome: Some(_) },
                )
                | (
                    OperationKind::Stop,
                    ObservedState::Stopped { .. } | ObservedState::Failed { .. },
                )
                | (OperationKind::Remove, ObservedState::Removed) => Some(OperationState::Complete),
                _ => None,
            };
            if let Some(state) = state {
                operation.state = state;
                transaction.execute(
                    "UPDATE operations SET record=?1 WHERE id=?2",
                    params![serde_json::to_string(&operation)?, operation.id.to_string()],
                )?;
            }
        }
        transaction.commit()?;
        Ok(true)
    }
}

fn request_in_transaction(
    transaction: &rusqlite::Transaction<'_>,
    id: InstanceId,
    request: RequestId,
    action: OperationKind,
    origin: crate::restart::Origin<'_>,
) -> Result<Operation, StoreError> {
    if action == OperationKind::Create {
        return Err(StoreError::Conflict(
            "use create with an instance specification".to_owned(),
        ));
    }
    if matches!(origin, crate::restart::Origin::Operator) {
        pools::access(transaction, id, true)?;
    }
    if matches!(origin, crate::restart::Origin::Operator) && request.is_internal() {
        return Err(StoreError::Conflict(
            "request ID belongs to an automatic restart operation".into(),
        ));
    }
    if find_intent(transaction, request)?.is_some() {
        return Err(StoreError::Conflict(
            "request ID was already used for a run request".to_owned(),
        ));
    }
    if let Some(old) = transaction
        .query_row(
            "SELECT record FROM operations WHERE request=?1",
            [request.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
    {
        let old: Operation = serde_json::from_str(&old)?;
        if old.source != origin.source() {
            return Err(StoreError::Conflict(
                "request ID belongs to a different lifecycle operation source".into(),
            ));
        }
        return if old.instance == id && old.action == action {
            Ok(old)
        } else {
            Err(StoreError::Conflict(
                "request ID was already used for another action or instance".to_owned(),
            ))
        };
    }
    let record = transaction
        .query_row(
            "SELECT record FROM instances WHERE id=?1",
            [id.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .ok_or_else(|| StoreError::NotFound(id.to_string()))?;
    let mut instance: Instance = serde_json::from_str(&record)?;
    if checkpoints::operation_busy(transaction, id)? || templates::operation_busy(transaction, id)?
    {
        return Err(StoreError::Conflict(
            "instance is owned by an active checkpoint or template capture".into(),
        ));
    }
    if action == OperationKind::Remove && checkpoints::pins_instance(transaction, id)? {
        return Err(StoreError::Conflict(
            "remove retained checkpoints before removing their instance".into(),
        ));
    }
    if action == OperationKind::Remove {
        workspaces::instance_removing(transaction, id)?;
    }
    if instance.job_group.is_some()
        && matches!(origin, crate::restart::Origin::Operator)
        && match action {
            OperationKind::Stop => {
                instance.desired == DesiredState::Absent
                    || instance.desired == DesiredState::Stopped
                        && !jobs::needs_operator_stop(transaction, &instance)?
            }
            OperationKind::Remove => instance.desired == DesiredState::Absent,
            _ => false,
        }
    {
        return Err(StoreError::Conflict(
            "group member already has this desired state; replay the accepted lifecycle request"
                .into(),
        ));
    }
    if action == OperationKind::Start
        && matches!(origin, crate::restart::Origin::Operator)
        && let Some(node) = instance.worker
    {
        drain::admit(transaction, node)?;
        failure::admit(transaction, node)?;
    }
    if matches!(action, OperationKind::Start | OperationKind::Remove)
        && management::busy(transaction, instance.id)?
    {
        return Err(StoreError::Busy(
            "instance disk is reserved by a management operation",
        ));
    }
    if action == OperationKind::Start
        && !matches!(origin, crate::restart::Origin::Job { .. })
        && workloads::owner(transaction, id)?.is_some_and(|workload| workload.job.is_some())
    {
        return Err(StoreError::Conflict(
            "finite job instances require workload retry; direct start would bypass run results and retry budgets".into(),
        ));
    }
    if action == OperationKind::Start
        && workloads::owner(transaction, id)?.is_some_and(|workload| {
            workload.state != crate::workload::Lifecycle::Active
                || !workload.replicas.iter().any(|replica| matches!(replica.state,crate::workload::State::Bound { instance: current } if current==id)
                    && !replica.rollout.as_ref().is_some_and(|rollout| !rollout.phase.terminal() && rollout.settings.strategy==crate::workload::UpdateStrategy::StopBeforeStart))
        })
    {
        return Err(StoreError::Conflict(
            "instance belongs to a workload being removed, a retired revision, or a managed replacement".into(),
        ));
    }
    if action == OperationKind::Start && instance.spec.auto_remove {
        return Err(StoreError::Conflict(
            "automatic-removal instances cannot be started; use a new run request".into(),
        ));
    }
    let stopped = matches!(
        instance.observed,
        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
    );
    if instance.desired == DesiredState::Absent {
        return Err(StoreError::Conflict(
            "instance removal is already in progress or complete".to_owned(),
        ));
    }
    if action == OperationKind::Remove && !stopped {
        return Err(StoreError::Conflict(
            "stop the instance and confirm termination before removal".to_owned(),
        ));
    }
    if action == OperationKind::Start {
        if retention::history_count(transaction, id)? >= crate::retention::HISTORY_CAPACITY {
            return Err(StoreError::Busy(
                "attempt history collection is pending; stop and removal remain available",
            ));
        }
        let unknown_recovery = matches!(origin, crate::restart::Origin::Policy { .. })
            && instance.spec.restart == crate::restart::Policy::UnlessStopped
            && matches!(instance.observed, ObservedState::Unknown { .. });
        if (!stopped && !unknown_recovery)
            || (instance.desired != DesiredState::Stopped && !unknown_recovery)
        {
            return Err(StoreError::Conflict(
                "start requires a stopped or failed instance; stop and confirm termination first"
                    .into(),
            ));
        }
        let mut previous = Attempt {
            id: instance.attempt,
            instance: id,
            observed: instance.observed.clone(),
        };
        if let crate::restart::Origin::Policy { previous: trigger }
        | crate::restart::Origin::Job {
            previous: Some(trigger),
        } = origin
            && matches!(trigger, ObservedState::Unknown { .. })
            && matches!(previous.observed, ObservedState::Stopped { outcome: None })
        {
            previous.observed = trigger.clone();
        }
        transaction.execute(
            "INSERT INTO attempt_history (id, instance, record) VALUES (?1, ?2, ?3)",
            params![
                previous.id.to_string(),
                id.to_string(),
                serde_json::to_string(&previous)?
            ],
        )?;
        if !crate::restart::unallocated_admission(&instance) {
            instance.previous_attempt = Some(instance.attempt);
        }
        instance.attempt = AttemptId::new();
        instance.startup_workspaces = workspaces::startup_mounts(transaction, id)?;
        instance.observed = ObservedState::Pending {
            stage: StartupStage::Admission,
            reason: None,
        };
        if !instance.spec.restart.is_never() {
            match origin {
                crate::restart::Origin::Operator
                | crate::restart::Origin::Rollout
                | crate::restart::Origin::Job { .. } => instance.restart.consecutive = 0,
                crate::restart::Origin::Policy { .. } => {
                    instance.restart.restarts = instance.restart.restarts.saturating_add(1)
                }
            }
            instance.restart.phase = crate::restart::Phase::Watching {
                running_since: None,
            };
        }
    }
    let operation = Operation {
        source: origin.source(),
        id: OperationId::new(),
        request,
        instance: id,
        attempt: Some(instance.attempt),
        action,
        state: if action == OperationKind::Stop && stopped {
            OperationState::Complete
        } else {
            OperationState::Pending
        },
    };
    instance.operation = operation.id;
    instance.desired = match action {
        OperationKind::Remove => DesiredState::Absent,
        OperationKind::Start => DesiredState::Running,
        OperationKind::Stop | OperationKind::Create => DesiredState::Stopped,
    };
    if action == OperationKind::Remove {
        jobs::instance_removing(transaction, &instance)?;
        instance.observed = ObservedState::Deleting;
    }
    if matches!(
        origin,
        crate::restart::Origin::Operator | crate::restart::Origin::Rollout
    ) && matches!(action, OperationKind::Stop | OperationKind::Remove)
        && !instance.spec.restart.is_never()
    {
        instance.restart.phase = crate::restart::Phase::Suspended;
    }
    transaction.execute(
        "UPDATE instances SET record=?1 WHERE id=?2",
        params![serde_json::to_string(&instance)?, id.to_string()],
    )?;
    transaction.execute(
        "INSERT INTO operations (id, request, record) VALUES (?1, ?2, ?3)",
        params![
            operation.id.to_string(),
            request.to_string(),
            serde_json::to_string(&operation)?
        ],
    )?;
    Ok(operation)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod run_intent_tests;

fn bind_copy_in(
    connection: &Connection,
    request: RequestId,
    instance: InstanceId,
    action: &cell_protocol::copy::Action,
) -> Result<(), StoreError> {
    let old: Option<(String, String)> = connection
        .query_row(
            "SELECT instance,action FROM copy_requests WHERE request=?1",
            [request.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((target, original)) = old {
        if target != instance.to_string() {
            return Err(StoreError::Conflict("copy request ID was already bound to a different instance; name reuse cannot retarget an upload".to_owned()));
        }
        let original: cell_protocol::copy::Action = serde_json::from_str(&original)?;
        if original != *action {
            return Err(StoreError::Conflict(
                "copy request ID was already bound to different contents or destination".to_owned(),
            ));
        }
        return Ok(());
    }
    let count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM copy_requests WHERE instance=?1",
        [instance.to_string()],
        |row| row.get(0),
    )?;
    if count >= cell_protocol::copy::MAX_HISTORY as i64 {
        return Err(StoreError::Conflict("copy request history limit reached for this instance; existing receipts remain available".to_owned()));
    }
    connection.execute(
        "INSERT INTO copy_requests(request,instance,action) VALUES(?1,?2,?3)",
        params![
            request.to_string(),
            instance.to_string(),
            serde_json::to_string(action)?
        ],
    )?;

    Ok(())
}
