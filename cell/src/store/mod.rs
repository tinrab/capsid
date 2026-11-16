mod agent;
mod authority;
mod autoscale;
mod autoscale_queue;
mod checkpoints;
mod children;
mod controller_volumes;
mod dispatch;
pub(crate) mod drain;
mod egress;
mod execution;
pub(crate) mod failure;
pub(crate) mod job_groups;
mod jobs;
mod journal;
mod ledgers;
mod management;
mod migrations;
mod node;
mod pools;
mod private_network;
mod publications;
mod receipts;
mod records;
mod registry;
mod registry_logins;
mod remote_logs;
mod restarts;
mod retention;
mod runs;
mod schema;
mod secrets;
mod sql;
mod templates;
pub(crate) mod volumes;
mod workload_sources;
pub(crate) mod workloads;
mod workspaces;

use std::{borrow::Cow, fmt, fs, io::ErrorKind, path::Path, str::FromStr, sync::Arc};

pub(crate) use authority::{
    Connection as Replicated, FIRST_MEMBER, Leadership, NOT_LEADER, check_recovery_projection,
    prepare_join, registry_path, serve_raft,
};
pub(crate) use dispatch::{recovery_ownership, referenced_images};
pub use journal::WorkerJournal;
pub use management::Lease as ManagementLease;
pub(crate) use management::reservations as management_reservations;
use migrations::migrate_controller;
pub(crate) use node::{check_enrollment_state, check_worker_cluster, cluster_worker};
pub use registry_logins::RegistryLogin;
pub(crate) use runs::has_local_instances;
use rusqlite::{Connection, OptionalExtension, params};
pub(crate) use schema::{Database, VERSION as SCHEMA_VERSION, open};
pub use sql::Selector;
pub(crate) use sql::Transactions;

use crate::{
    controllers::Status,
    domain::{
        self, Attempt, AttemptId, Completion, DesiredState, Instance, InstanceId, InstanceSpec,
        NodeId, ObservedState, Operation, OperationId, OperationKind, OperationState, RequestId,
        RunSpec, StartupStage, VolumeId, VolumeMount, VolumeMountRequest,
        restart::{Phase, Policy},
    },
    error::{Category, Error},
    host::StateLayout,
    ledger::Commits,
    logs::{COMPLETION_RETENTION, RetainedLog},
    restart::Origin,
    retention::HISTORY_CAPACITY,
    runs::{RunIntent, RunState},
    volume::{Volume, VolumeState},
    workload::{Lifecycle, State, UpdateStrategy},
};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("{resource} not found: {name}")]
    NotFound { resource: Resource, name: String },

    #[error("state filesystem: {0}")]
    Io(#[from] std::io::Error),

    #[error("controller recovery authority: {0}")]
    Authority(String),

    #[error("state database: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("controller consensus: {0}")]
    Raft(#[from] cell_raft::Error),

    #[error("state record: {0}")]
    Json(#[from] serde_json::Error),

    #[error("{0}")]
    Busy(&'static str),

    #[error("{0}")]
    QuotaExceeded(&'static str),

    #[error("{0}")]
    Conflict(String),

    #[error("{0}")]
    Denied(String),

    #[error("corrupt state record: {0}")]
    Corrupt(&'static str),

    #[error("{NOT_LEADER}")]
    NotLeader,

    #[error(transparent)]
    Rejected(Box<Error>),
}

impl From<Error> for StoreError {
    fn from(error: Error) -> Self {
        match error {
            Error::Store(error) => error,
            error => Self::Rejected(Box::new(error)),
        }
    }
}

impl From<cell_protocol::Error> for StoreError {
    fn from(error: cell_protocol::Error) -> Self {
        Self::Io(error.into())
    }
}

impl StoreError {
    pub(crate) fn not_found(resource: Resource, name: impl Into<String>) -> Self {
        Self::NotFound {
            resource,
            name: name.into(),
        }
    }

    pub(crate) fn invalid(message: impl Into<Cow<'static, str>>) -> Self {
        Error::invalid(message).into()
    }

    pub(crate) fn category(&self) -> Category {
        match self {
            Self::NotFound { .. } => Category::NotFound,
            Self::Busy(_) | Self::NotLeader => Category::Busy,
            Self::QuotaExceeded(_) => Category::QuotaExceeded,
            Self::Conflict(_) => Category::Conflict,
            Self::Denied(_) => Category::PermissionDenied,
            Self::Io(error) => Category::from_io(error),
            Self::Sqlite(error)
                if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DiskFull) =>
            {
                Category::StorageFull
            }
            Self::Raft(cell_raft::Error::NotLeader { .. }) => Category::Busy,
            Self::Rejected(error) => error.category(),
            Self::Authority(_)
            | Self::Corrupt(_)
            | Self::Sqlite(_)
            | Self::Raft(_)
            | Self::Json(_) => Category::Internal,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resource {
    Instance,

    Attempt,

    Template,

    Volume,

    Checkpoint,

    Workspace,

    Run,

    Workload,

    Ledger,

    Operation,

    Revision,

    JobRun,

    JobGroup,

    Pool,

    PrivateNetwork,

    EgressGrant,

    ManagementIntent,
}

impl fmt::Display for Resource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Instance => "instance",
            Self::Attempt => "attempt",
            Self::Template => "template",
            Self::Volume => "volume",
            Self::Checkpoint => "checkpoint",
            Self::Workspace => "workspace",
            Self::Run => "run request",
            Self::Workload => "workload",
            Self::Ledger => "ledger",
            Self::Operation => "operation",
            Self::Revision => "workload revision",
            Self::JobRun => "job run",
            Self::JobGroup => "job group",
            Self::Pool => "pool or claim",
            Self::PrivateNetwork => "private network",
            Self::EgressGrant => "network grant",
            Self::ManagementIntent => "management intent",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AuthorityEpoch(uuid::Uuid);

impl fmt::Display for AuthorityEpoch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for AuthorityEpoch {
    type Err = StoreError;

    fn from_str(value: &str) -> Result<Self, StoreError> {
        Self::from_record(value)
    }
}

impl AuthorityEpoch {
    fn from_record(value: &str) -> Result<Self, StoreError> {
        uuid::Uuid::parse_str(value)
            .map(Self)
            .map_err(|_| StoreError::Authority("invalid controller authority epoch".to_owned()))
    }
}

fn worker_authority(connection: &Connection) -> Result<Option<AuthorityEpoch>, StoreError> {
    let missing = || StoreError::Authority("worker authority binding is missing".to_owned());
    connection
        .query_row(
            "SELECT epoch FROM controller_authority WHERE id = 1",
            [],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()
        .map_err(|_| missing())?
        .ok_or_else(missing)?
        .map(|value| AuthorityEpoch::from_record(&value))
        .transpose()
}

pub(crate) fn check_controller_binding(root: &Path) -> Result<(), StoreError> {
    let path = root.worker_db();
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
        Ok(metadata) if !metadata.file_type().is_file() => {
            return Err(StoreError::Authority(
                "worker journal is not a regular file".to_owned(),
            ));
        }
        Ok(_) => {}
    }

    let connection = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let version: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version == 0 {
        // A journal that was never initialized holds no ownership or binding.
        return Ok(());
    }

    if version != SCHEMA_VERSION {
        return Err(StoreError::Conflict(format!(
            "unsupported worker database schema {version}"
        )));
    }

    node::read_identity(&connection)?;
    node::read_cluster(&connection)?;
    node::read_role(&connection)?;
    agent::read(&connection)?;
    execution::read(&connection)?;
    management::check_worker_tables(&connection)?;
    if let Some(epoch) = worker_authority(&connection)? {
        authority::check_bound_epoch(&root.controller_db(), &epoch)?;
    }
    Ok(())
}

pub struct ControllerStore {
    connection: authority::Connection,
}

impl records::Named for Instance {
    type Id = InstanceId;

    const RESOURCE: Resource = Resource::Instance;

    const BY_ID: &'static str = "SELECT record FROM instances WHERE id = ?1";

    const BY_NAME: &'static str = "SELECT record FROM instances WHERE name = ?1";
}

impl records::Named for Volume {
    type Id = VolumeId;

    const RESOURCE: Resource = Resource::Volume;

    const BY_ID: &'static str = "SELECT record FROM volumes WHERE id = ?1";

    const BY_NAME: &'static str = "SELECT record FROM volumes WHERE name = ?1";
}

pub(crate) fn find_volume(connection: &Connection, target: &str) -> Result<Volume, StoreError> {
    records::find_named(connection, target)
}

fn resolve_mounts(
    connection: &Connection,
    mounts: &[VolumeMountRequest],
) -> Result<Vec<VolumeMount>, StoreError> {
    VolumeMountRequest::validate_all(mounts)?;
    let mut selected = Vec::<VolumeMount>::new();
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

        selected.push(VolumeMount {
            volume: volume.id,
            target: mount.target.clone(),
            read_only: mount.read_only,
        });
    }
    Ok(selected)
}

fn validate_mounts(
    connection: &Connection,
    mounts: &[VolumeMount],
    worker: Option<NodeId>,
) -> Result<(), StoreError> {
    let requests: Vec<_> = mounts
        .iter()
        .map(|mount| VolumeMountRequest {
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

const INSTANCE_BY_CREATION: &str = "SELECT record FROM instances WHERE creation_request = ?1";

const OPERATION_BY_REQUEST: &str = "SELECT record FROM operations WHERE request = ?1";

const PENDING_OPERATIONS: &str = "
    SELECT record FROM operations
    WHERE json_extract(record, '$.instance') = ?1
        AND json_extract(record, '$.state.kind') = 'pending'";

const TRIM_COMPLETION_LOGS: &str = "
    DELETE FROM completion_logs WHERE rowid NOT IN (
        SELECT rowid FROM completion_logs ORDER BY rowid DESC LIMIT ?1
    )";

fn save_completion(
    connection: &Connection,
    instance: &mut Instance,
    application: &RetainedLog,
    serial: &RetainedLog,
) -> Result<(), StoreError> {
    for log in [application, serial] {
        log.validate()?;
    }

    instance.completion = Some(Completion {
        attempt: Attempt {
            id: instance.attempt,
            instance: instance.id,
            observed: instance.observed.clone(),
        },
        application_end: application.end,
        serial_end: serial.end,
    });
    connection.execute(
        "INSERT INTO completion_logs (instance, application, serial) VALUES (?1, ?2, ?3)",
        params![instance.id, &application.bytes, &serial.bytes],
    )?;
    connection.execute(TRIM_COMPLETION_LOGS, [COMPLETION_RETENTION as i64])?;
    connection.execute(
        "UPDATE instances SET record = ?1 WHERE id = ?2",
        params![records::encode(&*instance)?, instance.id],
    )?;
    Ok(())
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct Creation {
    pub instance: Instance,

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

    let Some(old) = records::get::<Instance>(connection, INSTANCE_BY_CREATION, [request])? else {
        return Ok(None);
    };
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

    let operation: String =
        connection.query_row(OPERATION_BY_REQUEST, [request], |row| row.get(0))?;
    Ok(Some(Creation {
        instance: old,
        operation: records::decode(&operation)?,
    }))
}

fn find_intent(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<RunIntent>, StoreError> {
    records::get(
        connection,
        "SELECT record FROM run_intents WHERE request = ?1",
        [request],
    )
}

fn find_instance(connection: &Connection, id: InstanceId) -> Result<Instance, StoreError> {
    records::find(
        connection,
        <Instance as records::Named>::BY_ID,
        [id],
        Resource::Instance,
        id,
    )
}

fn save_intent(connection: &Connection, intent: &RunIntent) -> Result<(), StoreError> {
    let name = matches!(intent.state, RunState::Pending { .. }).then_some(&intent.run.name);
    connection.execute(
        "UPDATE run_intents SET name = ?1, record = ?2 WHERE request = ?3",
        params![name, records::encode(intent)?, intent.request_id],
    )?;
    Ok(())
}

impl ControllerStore {
    pub(crate) fn authority_epoch(&self) -> Result<AuthorityEpoch, StoreError> {
        self.connection.epoch()
    }

    pub fn is_leader(&self) -> bool {
        self.connection.leader()
    }

    pub(crate) fn leadership(&self) -> Leadership {
        self.connection.leadership()
    }

    pub fn leader_address(&self) -> Option<String> {
        self.connection.leader_address()
    }

    pub(crate) fn promote_controllers(&self) -> Result<Vec<u64>, StoreError> {
        self.connection.promote_caught_up()
    }

    pub fn remove_controller(&self, member: u64) -> Result<(), StoreError> {
        self.connection.remove_member(member)
    }

    pub fn controllers(&self) -> Status {
        self.connection.status()
    }

    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let connection = authority::Connection::open(path)?;
        Ok(Self { connection })
    }

    pub(crate) fn ledger_commits(&self) -> Arc<Commits> {
        self.connection.ledger_commits()
    }

    pub(crate) fn bind_copy(
        &mut self,
        request: RequestId,
        instance: InstanceId,
        action: &cell_protocol::copy::Action,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        bind_copy_in(&tx, request, instance, action)?;
        tx.commit()?;
        Ok(())
    }

    pub fn get(&self, target: impl Selector) -> Result<Instance, StoreError> {
        records::find_named(&self.connection, &target.selector())
    }

    pub fn list(&self) -> Result<Vec<Instance>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM instances WHERE name IS NOT NULL ORDER BY name",
            [],
        )
    }

    pub fn operation(&self, id: OperationId) -> Result<Operation, StoreError> {
        records::find(
            &self.connection,
            "SELECT record FROM operations WHERE id = ?1",
            [id],
            Resource::Operation,
            id,
        )
    }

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

        records::get::<Operation>(&self.connection, OPERATION_BY_REQUEST, [request])?
            .map(|operation| {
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

    pub fn attempts(&self, target: impl Selector) -> Result<Vec<Attempt>, StoreError> {
        let target = &*target.selector();
        let instance = self.get(target)?;
        if let Some(completion) = instance.completion {
            return Ok(vec![completion.attempt]);
        }

        if matches!(instance.observed, ObservedState::Removed) {
            return Err(StoreError::not_found(
                Resource::Instance,
                format!("{target} data has been removed"),
            ));
        }
        self.execution_attempts(instance.id)
    }

    pub(crate) fn execution_attempts(&self, id: InstanceId) -> Result<Vec<Attempt>, StoreError> {
        let tx = self.connection.snapshot()?;
        let instance = find_instance(&tx, id)?;
        let mut history: Vec<Attempt> = records::list(
            &tx,
            "SELECT record FROM attempt_history WHERE instance = ?1 ORDER BY rowid",
            [instance.id],
        )?;
        history.push(Attempt {
            id: instance.attempt,
            instance: instance.id,
            observed: instance.observed,
        });
        Ok(history)
    }

    pub fn attempt(&self, target: &str, attempt: AttemptId) -> Result<Attempt, StoreError> {
        self.attempts(target)?
            .into_iter()
            .find(|record| record.id == attempt)
            .ok_or_else(|| {
                StoreError::not_found(
                    Resource::Attempt,
                    format!("{attempt} does not belong to instance {target} or is not retained"),
                )
            })
    }

    pub fn request(
        &mut self,
        id: InstanceId,
        request: RequestId,
        action: OperationKind,
    ) -> Result<Operation, StoreError> {
        let tx = self.connection.write()?;
        let operation = request_in_transaction(&tx, id, request, action, Origin::Operator)?;
        tx.commit()?;
        Ok(operation)
    }

    pub(crate) fn begin_auto_remove(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> Result<bool, StoreError> {
        let mut instance = self.get(id)?;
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

        let tx = self.connection.write()?;
        save_completion(&tx, &mut instance, application, serial)?;
        request_in_transaction(
            &tx,
            id,
            RequestId::new(),
            OperationKind::Remove,
            Origin::Operator,
        )?;
        tx.commit()?;
        Ok(true)
    }

    pub(crate) fn capture_service_completion(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> Result<(), StoreError> {
        let mut instance = self.get(id)?;
        if instance.attempt != attempt || instance.completion.is_some() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        save_completion(&tx, &mut instance, application, serial)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn completion_log(
        &self,
        id: InstanceId,
        serial: bool,
    ) -> Result<Option<RetainedLog>, StoreError> {
        let instance = self.get(id)?;
        let Some(completion) = instance.completion else {
            return Ok(None);
        };
        let end = if serial {
            completion.serial_end
        } else {
            completion.application_end
        };
        let query = if serial {
            "SELECT serial FROM completion_logs WHERE instance = ?1"
        } else {
            "SELECT application FROM completion_logs WHERE instance = ?1"
        };
        let bytes = self
            .connection
            .query_row(query, [id], |row| row.get::<_, Vec<u8>>(0))
            .optional()?
            .unwrap_or_default();
        let start = end
            .checked_sub(bytes.len() as u64)
            .ok_or_else(|| StoreError::Corrupt("completion log offsets"))?;
        let log = RetainedLog { start, end, bytes };
        log.validate()?;
        Ok(Some(log))
    }

    pub fn observe(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        observed: ObservedState,
    ) -> Result<bool, StoreError> {
        let mut instance = self.get(id)?;
        if !domain::accepts_observation(&instance, attempt, &observed) {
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
        let tx = self.connection.write()?;
        if observation == ObservedState::Removed {
            tx.execute("DELETE FROM attempt_history WHERE instance = ?1", [id])?;
        }

        tx.execute(
            "UPDATE instances SET name = ?1, record = ?2 WHERE id = ?3",
            params![
                if instance.observed == ObservedState::Removed {
                    None
                } else {
                    Some(&instance.spec.name)
                },
                records::encode(&instance)?,
                id
            ],
        )?;
        let pending: Vec<Operation> = records::list(&tx, PENDING_OPERATIONS, [id])?;
        for mut operation in pending {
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
                tx.execute(
                    "UPDATE operations SET record = ?1 WHERE id = ?2",
                    params![records::encode(&operation)?, operation.id],
                )?;
            }
        }

        tx.commit()?;
        Ok(true)
    }
}

fn request_in_transaction(
    tx: &rusqlite::Transaction<'_>,
    id: InstanceId,
    request: RequestId,
    action: OperationKind,
    origin: Origin<'_>,
) -> Result<Operation, StoreError> {
    if action == OperationKind::Create {
        return Err(StoreError::Conflict(
            "use create with an instance specification".to_owned(),
        ));
    }

    if matches!(origin, Origin::Operator) {
        pools::access(tx, id, true)?;
    }

    if matches!(origin, Origin::Operator) && request.is_internal() {
        return Err(StoreError::Conflict(
            "request ID belongs to an automatic restart operation".into(),
        ));
    }

    if find_intent(tx, request)?.is_some() {
        return Err(StoreError::Conflict(
            "request ID was already used for a run request".to_owned(),
        ));
    }

    if let Some(old) = records::get::<Operation>(tx, OPERATION_BY_REQUEST, [request])? {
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

    let mut instance = find_instance(tx, id)?;
    if checkpoints::operation_busy(tx, id)? || templates::operation_busy(tx, id)? {
        return Err(StoreError::Conflict(
            "instance is owned by an active checkpoint or template capture".into(),
        ));
    }

    if action == OperationKind::Remove && checkpoints::pins_instance(tx, id)? {
        return Err(StoreError::Conflict(
            "remove retained checkpoints before removing their instance".into(),
        ));
    }

    if action == OperationKind::Remove {
        workspaces::instance_removing(tx, id)?;
    }

    if instance.job_group.is_some()
        && matches!(origin, Origin::Operator)
        && match action {
            OperationKind::Stop => {
                instance.desired == DesiredState::Absent
                    || instance.desired == DesiredState::Stopped
                        && !jobs::needs_operator_stop(tx, &instance)?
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
        && matches!(origin, Origin::Operator)
        && let Some(node) = instance.worker
    {
        drain::admit(tx, node)?;
        failure::admit(tx, node)?;
    }

    if matches!(action, OperationKind::Start | OperationKind::Remove)
        && management::busy(tx, instance.id)?
    {
        return Err(StoreError::Busy(
            "instance disk is reserved by a management operation",
        ));
    }

    if action == OperationKind::Start
        && !matches!(origin, Origin::Job { .. })
        && workloads::owner(tx, id)?.is_some_and(|workload| workload.job.is_some())
    {
        return Err(StoreError::Conflict(
            "finite job instances require workload retry; direct start would bypass run results and retry budgets".into(),
        ));
    }

    if action == OperationKind::Start
        && workloads::owner(tx, id)?.is_some_and(|workload| {
            workload.state != Lifecycle::Active
                || !workload.replicas.iter().any(|replica| {
                    matches!(replica.state,State::Bound { instance: current } if current==id)
                        && !replica.rollout.as_ref().is_some_and(|rollout| {
                            !rollout.phase.terminal()
                                && rollout.settings.strategy == UpdateStrategy::StopBeforeStart
                        })
                })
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
        if retention::history_count(tx, id)? >= HISTORY_CAPACITY {
            return Err(StoreError::Busy(
                "attempt history collection is pending; stop and removal remain available",
            ));
        }

        let unknown_recovery = matches!(origin, Origin::Policy { .. })
            && instance.spec.restart == Policy::UnlessStopped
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
        if let Origin::Policy { previous: trigger }
        | Origin::Job {
            previous: Some(trigger),
        } = origin
            && matches!(trigger, ObservedState::Unknown { .. })
            && matches!(previous.observed, ObservedState::Stopped { outcome: None })
        {
            previous.observed = trigger.clone();
        }

        tx.execute(
            "INSERT INTO attempt_history (id, instance, record) VALUES (?1, ?2, ?3)",
            params![previous.id, id, records::encode(&previous)?],
        )?;
        if !crate::restart::unallocated_admission(&instance) {
            instance.previous_attempt = Some(instance.attempt);
        }

        instance.attempt = AttemptId::new();
        instance.startup_workspaces = workspaces::startup_mounts(tx, id)?;
        instance.observed = ObservedState::Pending {
            stage: StartupStage::Admission,
            reason: None,
        };
        if !instance.spec.restart.is_never() {
            match origin {
                Origin::Operator | Origin::Rollout | Origin::Job { .. } => {
                    instance.restart.consecutive = 0
                }
                Origin::Policy { .. } => {
                    instance.restart.restarts = instance.restart.restarts.saturating_add(1)
                }
            }

            instance.restart.phase = Phase::Watching {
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
        jobs::instance_removing(tx, &instance)?;
        instance.observed = ObservedState::Deleting;
    }

    if matches!(origin, Origin::Operator | Origin::Rollout)
        && matches!(action, OperationKind::Stop | OperationKind::Remove)
        && !instance.spec.restart.is_never()
    {
        instance.restart.phase = Phase::Suspended;
    }

    tx.execute(
        "UPDATE instances SET record = ?1 WHERE id = ?2",
        params![records::encode(&instance)?, id],
    )?;
    tx.execute(
        "INSERT INTO operations (id, request, record) VALUES (?1, ?2, ?3)",
        params![operation.id, request, records::encode(&operation)?],
    )?;
    Ok(operation)
}

fn bind_copy_in(
    connection: &Connection,
    request: RequestId,
    instance: InstanceId,
    action: &cell_protocol::copy::Action,
) -> Result<(), StoreError> {
    let old: Option<(InstanceId, String)> = connection
        .query_row(
            "SELECT instance, action FROM copy_requests WHERE request = ?1",
            [request],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((target, original)) = old {
        if target != instance {
            return Err(StoreError::Conflict("copy request ID was already bound to a different instance; name reuse cannot retarget an upload".to_owned()));
        }

        let original: cell_protocol::copy::Action = records::decode(&original)?;
        if original != *action {
            return Err(StoreError::Conflict(
                "copy request ID was already bound to different contents or destination".to_owned(),
            ));
        }
        return Ok(());
    }

    records::ensure_capacity(
        connection,
        "SELECT COUNT(*) FROM copy_requests WHERE instance = ?1",
        [instance],
        cell_protocol::copy::MAX_HISTORY as u64,
        StoreError::Conflict("copy request history limit reached for this instance; existing receipts remain available".to_owned()),
    )?;
    connection.execute(
        "INSERT INTO copy_requests (request, instance, action) VALUES (?1, ?2, ?3)",
        params![request, instance, records::encode(action)?],
    )?;

    Ok(())
}

#[cfg(test)]
mod tests;
