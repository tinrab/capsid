use capsid_authority::Transaction;
use capsid_model::{
    Attempt, AttemptId, Completion, DesiredState, Instance, InstanceId, InstanceSpec, NodeId,
    ObservedState, Operation, OperationId, OperationKind, OperationState, ProjectId, RequestId,
    RunSpec, StartupStage, VolumeId, VolumeMount, VolumeMountRequest,
    api::Creation,
    logs::{COMPLETION_RETENTION, LogStream, RetainedLog},
    restart::{Origin, Phase, Policy},
    run::RunIntent,
    volume::{self, Volume},
    workload::{Lifecycle, State, UpdateStrategy, Workload},
};
use capsid_worker_journal::HISTORY_CAPACITY;
use rusqlite::{Connection, OptionalExtension, params};

use crate::{
    controller::{
        ControllerStore, PoolAccess, Resource, StoreError, Target, checkpoints, drain, failure,
        jobs, management, pools, projects::quota, records, retention, templates, workloads,
        workspaces,
    },
    named,
};

pub fn find_volume(
    connection: &Connection,
    scope: Option<ProjectId>,
    target: impl Into<Target<VolumeId>>,
) -> Result<Volume, StoreError> {
    named::find_named(connection, scope, target)
}

pub(crate) fn resolve_mounts(
    connection: &Connection,
    project: ProjectId,
    mounts: &[VolumeMountRequest],
) -> Result<Vec<VolumeMount>, StoreError> {
    VolumeMountRequest::validate_all(mounts)?;
    let mut selected = Vec::<VolumeMount>::new();
    for mount in mounts {
        let volume = find_volume(connection, Some(project), &mount.volume)?;
        if volume.state != volume::State::Ready {
            return Err(StoreError::conflict(format!(
                "volume {} is not ready",
                volume.spec.name
            )));
        }

        if selected.iter().any(|old| old.volume == volume.id) {
            return Err(StoreError::conflict(
                "a volume cannot be attached twice, including through name and ID aliases",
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

pub(crate) fn validate_placed_mounts(
    connection: &Connection,
    project: ProjectId,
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
    resolve_mounts(connection, project, &requests)?;
    for mount in mounts {
        let volume = find_volume(connection, Some(project), mount.volume)?;
        if volume.worker != worker {
            return Err(StoreError::conflict(
                "volume storage belongs to a different node than the selected execution target",
            ));
        }
    }
    Ok(())
}

pub(crate) const INSTANCE_BY_CREATION: &str =
    "SELECT record FROM instances WHERE creation_request = ?1";

pub(crate) const OPERATION_BY_REQUEST: &str = "SELECT record FROM operations WHERE request = ?1";

const INSERT_INSTANCE: &str = "
    INSERT INTO instances (id, name, creation_request, worker, attempt, state, record, project)
    VALUES (?1, ?2, ?3, ?4, ?5, json_extract(?6, '$.observed.kind'), ?6, ?7)";

const UPDATE_INSTANCE: &str = "
    UPDATE instances SET name = ?2, worker = ?3, attempt = ?4,
        state = json_extract(?5, '$.observed.kind'), record = ?5
    WHERE id = ?1";

const INSERT_OPERATION: &str = "
    INSERT INTO operations (id, request, instance, state, record)
    VALUES (?1, ?2, ?3, json_extract(?4, '$.state.kind'), ?4)";

const UPDATE_OPERATION: &str =
    "UPDATE operations SET state = json_extract(?2, '$.state.kind'), record = ?2 WHERE id = ?1";

const PENDING_OPERATIONS: &str =
    "SELECT record FROM operations WHERE instance = ?1 AND state = 'pending'";

const TRIM_COMPLETION_LOGS: &str = "
    DELETE FROM completion_logs WHERE rowid NOT IN (
        SELECT rowid FROM completion_logs ORDER BY rowid DESC LIMIT ?1
    )";

fn live_name(instance: &Instance) -> Option<&str> {
    (instance.observed != ObservedState::Removed && instance.replaced_by.is_none())
        .then_some(instance.spec.name.as_str())
}

pub(crate) fn insert_instance(
    connection: &Connection,
    request: RequestId,
    instance: &Instance,
) -> Result<(), StoreError> {
    connection
        .prepare_cached(INSERT_INSTANCE)?
        .execute(params![
            instance.id,
            live_name(instance),
            request,
            instance.worker,
            instance.attempt,
            records::encode(instance)?,
            instance.project
        ])?;
    Ok(())
}

pub(crate) fn put_instance(connection: &Connection, instance: &Instance) -> Result<(), StoreError> {
    connection
        .prepare_cached(UPDATE_INSTANCE)?
        .execute(params![
            instance.id,
            live_name(instance),
            instance.worker,
            instance.attempt,
            records::encode(instance)?
        ])?;
    Ok(())
}

pub(crate) fn insert_operation(
    connection: &Connection,
    operation: &Operation,
) -> Result<(), StoreError> {
    connection
        .prepare_cached(INSERT_OPERATION)?
        .execute(params![
            operation.id,
            operation.request,
            operation.instance,
            records::encode(operation)?
        ])?;
    Ok(())
}

pub(crate) fn put_operation(
    connection: &Connection,
    operation: &Operation,
) -> Result<(), StoreError> {
    connection
        .prepare_cached(UPDATE_OPERATION)?
        .execute(params![operation.id, records::encode(operation)?])?;
    Ok(())
}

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
    put_instance(connection, instance)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Capture {
    AutoRemove,

    Service,
}

impl Capture {
    fn admits(self, instance: &Instance, attempt: AttemptId) -> bool {
        if instance.attempt != attempt || instance.completion.is_some() {
            return false;
        }
        match self {
            Self::Service => true,
            Self::AutoRemove => {
                instance.spec.auto_remove
                    && instance.desired != DesiredState::Absent
                    && matches!(
                        instance.observed,
                        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                    )
            }
        }
    }
}

pub(crate) enum CreationLookup<'a> {
    Resolved(&'a InstanceSpec),
    Named(&'a RunSpec),
}

pub(crate) fn find_creation(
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
            return Err(StoreError::conflict(
                "request ID was already used with different creation input",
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
        return Err(StoreError::conflict(
            "request ID was already used with different creation input",
        ));
    }

    let operation: String =
        connection.query_row(OPERATION_BY_REQUEST, [request], |row| row.get(0))?;
    Ok(Some(Creation {
        instance: old,
        operation: records::decode(&operation)?,
    }))
}

pub(crate) fn find_intent(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<RunIntent>, StoreError> {
    records::get(
        connection,
        "SELECT record FROM run_intents WHERE request = ?1",
        [request],
    )
}

pub(crate) fn find_instance(
    connection: &Connection,
    id: InstanceId,
) -> Result<Instance, StoreError> {
    named::find_id::<Instance>(connection, &id)
}

pub(crate) fn save_intent(connection: &Connection, intent: &RunIntent) -> Result<(), StoreError> {
    let name = matches!(intent.state, capsid_model::run::State::Pending { .. })
        .then_some(&intent.run.name);
    connection.execute(
        "UPDATE run_intents SET name = ?1, record = ?2 WHERE request = ?3",
        params![name, records::encode(intent)?, intent.request_id],
    )?;
    Ok(())
}

impl ControllerStore {
    pub fn bind_copy(
        &mut self,
        request: RequestId,
        instance: InstanceId,
        action: &capsid_protocol::copy::Action,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        bind_copy_in(&tx, request, instance, action)?;
        tx.commit()?;
        Ok(())
    }

    pub fn find_instance(
        &self,
        target: impl Into<Target<InstanceId>>,
    ) -> Result<Instance, StoreError> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn list_instances(&self) -> Result<Vec<Instance>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM instances WHERE name IS NOT NULL AND (?1 IS NULL OR project = ?1)
             ORDER BY name",
            [self.scope],
        )
    }

    pub fn find_operation(&self, id: OperationId) -> Result<Operation, StoreError> {
        records::find(
            &self.connection,
            "SELECT record FROM operations WHERE id = ?1 AND (?2 IS NULL OR EXISTS(
                SELECT 1 FROM instances WHERE instances.id = operations.instance
                AND instances.project = ?2))",
            params![id, self.scope],
            Resource::Operation,
            id,
        )
    }

    pub fn get_operation_for_request(
        &self,
        request: RequestId,
        instance: InstanceId,
        action: OperationKind,
    ) -> Result<Option<Operation>, StoreError> {
        if request.is_internal() {
            return Err(StoreError::conflict(
                "request ID belongs to an automatic restart operation",
            ));
        }

        records::get::<Operation>(&self.connection, OPERATION_BY_REQUEST, [request])?
            .map(|operation| {
                if operation.instance != instance || operation.action != action {
                    return Err(StoreError::conflict(
                        "request ID was already used for another action or instance",
                    ));
                }

                if !operation.source.is_operator() {
                    return Err(StoreError::conflict(
                        "request ID belongs to an automatic restart operation",
                    ));
                }
                Ok(operation)
            })
            .transpose()
    }

    pub fn list_attempts(
        &self,
        target: impl Into<Target<InstanceId>>,
    ) -> Result<Vec<Attempt>, StoreError> {
        let target = target.into();
        let instance = self.find_instance(target.clone())?;
        if let Some(completion) = instance.completion {
            return Ok(vec![completion.attempt]);
        }

        if matches!(instance.observed, ObservedState::Removed) {
            return Err(StoreError::not_found(
                Resource::Instance,
                format!("{target} data has been removed"),
            ));
        }
        self.list_execution_attempts(instance.id)
    }

    pub fn list_execution_attempts(&self, id: InstanceId) -> Result<Vec<Attempt>, StoreError> {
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

    pub fn find_attempt(&self, target: &str, attempt: AttemptId) -> Result<Attempt, StoreError> {
        self.list_attempts(target)?
            .into_iter()
            .find(|record| record.id == attempt)
            .ok_or_else(|| {
                StoreError::not_found(
                    Resource::Attempt,
                    format!("{attempt} does not belong to instance {target} or is not retained"),
                )
            })
    }

    pub fn request_operation(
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

    pub fn begin_auto_remove(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> Result<bool, StoreError> {
        self.capture_completion(id, attempt, application, serial, Capture::AutoRemove)
    }

    pub fn capture_service_completion(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> Result<(), StoreError> {
        self.capture_completion(id, attempt, application, serial, Capture::Service)?;
        Ok(())
    }

    fn capture_completion(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
        capture: Capture,
    ) -> Result<bool, StoreError> {
        let mut instance = find_instance(&self.connection, id)?;
        if !capture.admits(&instance, attempt) {
            return Ok(false);
        }

        let tx = self.connection.write()?;
        save_completion(&tx, &mut instance, application, serial)?;
        if capture == Capture::AutoRemove {
            request_in_transaction(
                &tx,
                id,
                RequestId::new(),
                OperationKind::Remove,
                Origin::Operator,
            )?;
        }

        tx.commit()?;
        Ok(true)
    }

    pub fn get_completion_log(
        &self,
        id: InstanceId,
        stream: LogStream,
    ) -> Result<Option<RetainedLog>, StoreError> {
        let instance = find_instance(&self.connection, id)?;
        let Some(completion) = instance.completion else {
            return Ok(None);
        };
        let (end, query) = match stream {
            LogStream::Application => (
                completion.application_end,
                "SELECT application FROM completion_logs WHERE instance = ?1",
            ),
            LogStream::Serial => (
                completion.serial_end,
                "SELECT serial FROM completion_logs WHERE instance = ?1",
            ),
        };
        let bytes = self
            .connection
            .query_row(query, [id], |row| row.get::<_, Vec<u8>>(0))
            .optional()?
            .unwrap_or_default();
        let start = end
            .checked_sub(bytes.len() as u64)
            .ok_or_else(|| StoreError::corrupt("completion log offsets"))?;
        let log = RetainedLog { start, end, bytes };
        log.validate()?;
        Ok(Some(log))
    }

    pub fn observe_instance(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        observed: ObservedState,
    ) -> Result<bool, StoreError> {
        let mut instance = self.find_instance(id)?;
        if !capsid_model::accepts_observation(&instance, attempt, &observed) {
            return Ok(false);
        }

        let observation = observed.clone();
        let desired = if matches!(
            observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        ) {
            DesiredState::Stopped
        } else {
            instance.desired
        };
        // Workers report the same observation on every pass, and each write
        // commits through the replicated log, so a repeat that settles nothing
        // is not written.
        if instance.observed == observation
            && instance.desired == desired
            && !settles_any(&self.connection, id, attempt, &observation)?
        {
            return Ok(true);
        }

        instance.desired = desired;
        instance.observed = observed;
        let tx = self.connection.write()?;
        if observation == ObservedState::Removed {
            tx.execute("DELETE FROM attempt_history WHERE instance = ?1", [id])?;
        }

        put_instance(&tx, &instance)?;
        settle_operations(&tx, id, attempt, &observation)?;
        tx.commit()?;
        Ok(true)
    }
}

fn settle_operations(
    tx: &Connection,
    id: InstanceId,
    attempt: AttemptId,
    observation: &ObservedState,
) -> Result<(), StoreError> {
    let pending: Vec<Operation> = records::list(tx, PENDING_OPERATIONS, [id])?;
    for mut operation in pending {
        if operation
            .attempt
            .is_some_and(|selected| selected != attempt)
        {
            continue;
        }

        if let Some(state) = settled_state(operation.action, observation) {
            operation.state = state;
            put_operation(tx, &operation)?;
        }
    }
    Ok(())
}

fn settles_any(
    connection: &Connection,
    id: InstanceId,
    attempt: AttemptId,
    observation: &ObservedState,
) -> Result<bool, StoreError> {
    let pending: Vec<Operation> = records::list(connection, PENDING_OPERATIONS, [id])?;
    Ok(pending.into_iter().any(|operation| {
        operation.attempt.is_none_or(|selected| selected == attempt)
            && settled_state(operation.action, observation).is_some()
    }))
}

fn settled_state(action: OperationKind, observation: &ObservedState) -> Option<OperationState> {
    match (action, observation) {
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
            reason: "execution stopped before application launch could be confirmed".to_owned(),
        }),
        (
            OperationKind::Create | OperationKind::Start,
            ObservedState::Running { .. } | ObservedState::Stopped { outcome: Some(_) },
        )
        | (OperationKind::Stop, ObservedState::Stopped { .. } | ObservedState::Failed { .. })
        | (OperationKind::Remove, ObservedState::Removed) => Some(OperationState::Complete),
        _ => None,
    }
}

pub(crate) fn request_in_transaction(
    tx: &Transaction<'_>,
    id: InstanceId,
    request: RequestId,
    action: OperationKind,
    origin: Origin<'_>,
) -> Result<Operation, StoreError> {
    check_request(tx, id, request, action, origin)?;
    if let Some(old) = replayed_operation(tx, id, request, action, origin)? {
        return Ok(old);
    }

    let mut instance = find_instance(tx, id)?;
    admit_owners(tx, &instance, action, origin)?;
    admit_execution(tx, &instance, action, origin)?;
    let stopped = check_lifecycle(&instance, action)?;
    if action == OperationKind::Start {
        begin_attempt(tx, &mut instance, origin, stopped)?;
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
    apply_operation(tx, &mut instance, &operation, origin)?;
    put_instance(tx, &instance)?;
    insert_operation(tx, &operation)?;
    Ok(operation)
}

fn check_request(
    tx: &Connection,
    id: InstanceId,
    request: RequestId,
    action: OperationKind,
    origin: Origin<'_>,
) -> Result<(), StoreError> {
    if action == OperationKind::Create {
        return Err(StoreError::conflict(
            "use create with an instance specification",
        ));
    }

    if matches!(origin, Origin::Operator) {
        pools::access(tx, id, PoolAccess::Lifecycle)?;
    }

    if matches!(origin, Origin::Operator) && request.is_internal() {
        return Err(StoreError::conflict(
            "request ID belongs to an automatic restart operation",
        ));
    }

    if find_intent(tx, request)?.is_some() {
        return Err(StoreError::conflict(
            "request ID was already used for a run request",
        ));
    }
    Ok(())
}

fn replayed_operation(
    tx: &Connection,
    id: InstanceId,
    request: RequestId,
    action: OperationKind,
    origin: Origin<'_>,
) -> Result<Option<Operation>, StoreError> {
    let Some(old) = records::get::<Operation>(tx, OPERATION_BY_REQUEST, [request])? else {
        return Ok(None);
    };
    if old.source != origin.source() {
        return Err(StoreError::conflict(
            "request ID belongs to a different lifecycle operation source",
        ));
    }

    if old.instance == id && old.action == action {
        Ok(Some(old))
    } else {
        Err(StoreError::conflict(
            "request ID was already used for another action or instance",
        ))
    }
}

fn admit_owners(
    tx: &Connection,
    instance: &Instance,
    action: OperationKind,
    origin: Origin<'_>,
) -> Result<(), StoreError> {
    let id = instance.id;
    if checkpoints::operation_busy(tx, id)? || templates::operation_busy(tx, id)? {
        return Err(StoreError::conflict(
            "instance is owned by an active checkpoint or template capture",
        ));
    }

    if action == OperationKind::Remove && checkpoints::pins_instance(tx, id)? {
        return Err(StoreError::conflict(
            "remove retained checkpoints before removing their instance",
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
                        && !jobs::needs_operator_stop(tx, instance)?
            }
            OperationKind::Remove => instance.desired == DesiredState::Absent,
            _ => false,
        }
    {
        return Err(StoreError::conflict(
            "group member already has this desired state; replay the accepted lifecycle request",
        ));
    }
    Ok(())
}

fn admit_execution(
    tx: &Connection,
    instance: &Instance,
    action: OperationKind,
    origin: Origin<'_>,
) -> Result<(), StoreError> {
    let id = instance.id;
    if action == OperationKind::Start
        && matches!(origin, Origin::Operator)
        && let Some(node) = instance.worker
    {
        drain::admit(tx, node)?;
        failure::admit(tx, node)?;
    }

    if matches!(action, OperationKind::Start | OperationKind::Remove) && management::busy(tx, id)? {
        return Err(StoreError::busy(
            "instance disk is reserved by a management operation",
        ));
    }

    if action != OperationKind::Start {
        return Ok(());
    }

    if !matches!(origin, Origin::Job { .. })
        && workloads::owner(tx, id)?.is_some_and(|workload| workload.job.is_some())
    {
        return Err(StoreError::conflict(
            "finite job instances require workload retry; direct start would bypass run results and retry budgets",
        ));
    }

    if workloads::owner(tx, id)?.is_some_and(|workload| !workload_admits_start(&workload, id)) {
        return Err(StoreError::conflict(
            "instance belongs to a workload being removed, a retired revision, or a managed replacement",
        ));
    }

    if instance.spec.auto_remove {
        return Err(StoreError::conflict(
            "automatic-removal instances cannot be started; use a new run request",
        ));
    }

    // Restarts and recovery pass at the limit; an operator's start of a
    // stopped instance takes compute again.
    if matches!(origin, Origin::Operator)
        && !quota::counts_running(instance)
        && !quota::is_child_instance(tx, instance.id)?
    {
        quota::admit(tx, instance.project, &quota::running(&instance.spec))?;
    }
    Ok(())
}

fn workload_admits_start(workload: &Workload, id: InstanceId) -> bool {
    workload.state == Lifecycle::Active
        && workload.replicas.iter().any(|replica| {
            matches!(replica.state, State::Bound { instance: current } if current == id)
                && !replica.rollout.as_ref().is_some_and(|rollout| {
                    !rollout.phase.terminal()
                        && rollout.settings.strategy == UpdateStrategy::StopBeforeStart
                })
        })
}

fn check_lifecycle(instance: &Instance, action: OperationKind) -> Result<bool, StoreError> {
    let stopped = matches!(
        instance.observed,
        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
    );
    if instance.desired == DesiredState::Absent {
        return Err(StoreError::conflict(
            "instance removal is already in progress or complete",
        ));
    }

    if action == OperationKind::Remove && !stopped {
        return Err(StoreError::conflict(
            "stop the instance and confirm termination before removal",
        ));
    }
    Ok(stopped)
}

fn begin_attempt(
    tx: &Connection,
    instance: &mut Instance,
    origin: Origin<'_>,
    stopped: bool,
) -> Result<(), StoreError> {
    let id = instance.id;
    if retention::history_count(tx, id)? >= HISTORY_CAPACITY {
        return Err(StoreError::busy(
            "attempt history collection is pending; stop and removal remain available",
        ));
    }

    let unknown_recovery = matches!(origin, Origin::Policy { .. })
        && instance.spec.restart == Policy::UnlessStopped
        && matches!(instance.observed, ObservedState::Unknown { .. });
    if (!stopped && !unknown_recovery)
        || (instance.desired != DesiredState::Stopped && !unknown_recovery)
    {
        return Err(StoreError::conflict(
            "start requires a stopped or failed instance; stop and confirm termination first",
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
    if !capsid_model::restart::unallocated_admission(instance) {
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
    Ok(())
}

fn apply_operation(
    tx: &Transaction<'_>,
    instance: &mut Instance,
    operation: &Operation,
    origin: Origin<'_>,
) -> Result<(), StoreError> {
    let action = operation.action;
    instance.operation = operation.id;
    instance.desired = match action {
        OperationKind::Remove => DesiredState::Absent,
        OperationKind::Start => DesiredState::Running,
        OperationKind::Stop | OperationKind::Create => DesiredState::Stopped,
    };
    if action == OperationKind::Remove {
        jobs::instance_removing(tx, instance)?;
        instance.observed = ObservedState::Deleting;
    }

    if matches!(origin, Origin::Operator | Origin::Rollout)
        && matches!(action, OperationKind::Stop | OperationKind::Remove)
        && !instance.spec.restart.is_never()
    {
        instance.restart.phase = Phase::Suspended;
    }
    Ok(())
}

pub(crate) fn bind_copy_in(
    connection: &Connection,
    request: RequestId,
    instance: InstanceId,
    action: &capsid_protocol::copy::Action,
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
            return Err(StoreError::conflict(
                "copy request ID was already bound to a different instance; name reuse cannot retarget an upload",
            ));
        }

        let original: capsid_protocol::copy::Action = records::decode(&original)?;
        if original != *action {
            return Err(StoreError::conflict(
                "copy request ID was already bound to different contents or destination",
            ));
        }
        return Ok(());
    }

    records::ensure_capacity(
        connection,
        "SELECT COUNT(*) FROM copy_requests WHERE instance = ?1",
        [instance],
        capsid_protocol::copy::MAX_HISTORY as u64,
        StoreError::quota_exceeded(
            "copy request history limit reached for this instance; existing receipts remain available",
        ),
    )?;
    connection.execute(
        "INSERT INTO copy_requests (request, instance, action) VALUES (?1, ?2, ?3)",
        params![request, instance, records::encode(action)?],
    )?;

    Ok(())
}
