mod change;

use capsid_core::len_u64;
use capsid_database::{
    Resource, Result, StoreError,
    records::{self, Page},
    target::Target,
};
use capsid_model::{
    Attempt, AttemptId, Completion, DesiredState, Instance, InstanceId, InstanceSpec,
    ObservedState, Operation, OperationId, OperationKind, OperationState, ProjectId, RequestId,
    RunSpec, StartupStage, StopsFor, Validate,
    api::Creation,
    event::{Detail, Kind as EventKind},
    execution::HISTORY_CAPACITY,
    logs::{LogStream, RetainedLog},
    restart::{self, Origin, Phase, Policy},
    run::{self, RunIntent},
    time::UnixMillis,
    workload::{Lifecycle, State, UpdateStrategy, Workload},
};
use capsid_protocol::copy;
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, PoolAccess, checkpoints, events, jobs, kept_logs, management, placement,
        pools,
        projects::{self, quota},
        retention, saves, workloads, workspaces,
    },
    named, receipts,
    scope::{Scope, in_projects, in_scope},
};

const INSTANCE_BY_REQUEST: &str = "SELECT record FROM instances WHERE creation_request = ?1";

const PAGE_INSTANCES: &str = concat!(
    "
    SELECT id, record FROM instances
    WHERE name IS NOT NULL
        AND (?2 IS NULL OR id > ?2)
        AND (",
    in_scope!("?1"),
    ")
    ORDER BY id"
);

const LIST_LIVE_INSTANCES: &str = concat!(
    "
    SELECT record FROM instances
    WHERE name IS NOT NULL
        AND (",
    in_scope!("?1"),
    ")
    ORDER BY name"
);

// The instances that ended and have a restart to decide or to wait for.
const LIST_ENDED_INSTANCES: &str = "
    SELECT record FROM instances
    WHERE state IN ('stopped', 'failed', 'interrupted', 'unknown')
        AND name IS NOT NULL
        AND json_extract(record, '$.restart.phase.kind') IN ('watching', 'backoff')
    ORDER BY rowid";

const LIST_LEAVING_INSTANCES: &str = "
    SELECT record FROM instances
    WHERE state IN ('stopped', 'failed', 'interrupted')
        AND name IS NOT NULL
        AND json_extract(record, '$.stops_for') = 'remove'
    ORDER BY rowid";

const OPERATION_BY_ID: &str = "SELECT record FROM operations WHERE id = ?1";

const OPERATION_BY_REQUEST: &str = "SELECT record FROM operations WHERE request = ?1";

const INSERT_INSTANCE: &str = "
    INSERT INTO instances
        (id, name, creation_request, node, attempt, image, state, record, project)
    VALUES (?1, ?2, ?3, ?4, ?5, json_extract(?6, '$.spec.image'),
        json_extract(?6, '$.observed.kind'), ?6, ?7)";

const UPDATE_INSTANCE: &str = "
    UPDATE instances SET name = ?2, node = ?3, attempt = ?4,
        state = json_extract(?5, '$.observed.kind'), record = ?5
    WHERE id = ?1";

const INSERT_OPERATION: &str = "
    INSERT INTO operations (id, request, instance, state, record)
    VALUES (?1, ?2, ?3, json_extract(?4, '$.state.kind'), ?4)";

const UPDATE_RUN_INTENT: &str = "UPDATE run_intents SET name = ?2, record = ?3 WHERE request = ?1";

const UPDATE_OPERATION: &str =
    "UPDATE operations SET state = json_extract(?2, '$.state.kind'), record = ?2 WHERE id = ?1";

const LIST_PENDING_OPERATIONS: &str =
    "SELECT record FROM operations WHERE instance = ?1 AND state = 'pending'";

const INSERT_COMPLETION_LOG: &str = "
    INSERT INTO completion_logs (instance, application, serial, project, position, bytes)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

const RUN_INTENT_BY_REQUEST: &str = "SELECT record FROM run_intents WHERE request = ?1";

const OPERATION_IN_SCOPE: &str = concat!(
    "
    SELECT record FROM operations
    WHERE id = ?1 AND (?2 IS NULL OR EXISTS(
        SELECT 1 FROM instances
        WHERE instances.id = operations.instance AND ",
    in_projects!("instances.project", "?2"),
    "))"
);

const LIST_ATTEMPT_HISTORY: &str =
    "SELECT record FROM attempt_history WHERE instance = ?1 ORDER BY rowid";

const APPLICATION_LOG: &str = "SELECT application FROM completion_logs WHERE instance = ?1";

const SERIAL_LOG: &str = "SELECT serial FROM completion_logs WHERE instance = ?1";

const DELETE_ATTEMPT_HISTORY: &str = "DELETE FROM attempt_history WHERE instance = ?1";

pub(crate) const INSERT_ATTEMPT_HISTORY: &str =
    "INSERT INTO attempt_history (id, instance, record) VALUES (?1, ?2, ?3)";

const COPY_REQUEST_BY_REQUEST: &str =
    "SELECT instance, action FROM copy_requests WHERE request = ?1";

const COUNT_COPY_REQUESTS_BY_INSTANCE: &str =
    "SELECT COUNT(*) FROM copy_requests WHERE instance = ?1";

const INSERT_COPY_REQUEST: &str =
    "INSERT INTO copy_requests (request, instance, action) VALUES (?1, ?2, ?3)";

named::named!(Instance {
    id: InstanceId,
    resource: Instance,
    table: "instances"
});

impl events::Evented for Instance {
    const KIND: EventKind = EventKind::Instance;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.spec.name.to_string())
    }

    fn state(&self) -> String {
        self.observed.kind().to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let mut details = Vec::new();
        if before.is_none_or(|before| before.worker != after.worker) {
            details.push(Detail::Worker {
                worker: after.worker,
            });
        }

        if before.is_some_and(|before| before.attempt != after.attempt) {
            details.push(Detail::Attempt {
                attempt: after.attempt,
            });
        }

        if let Some(save) = after.saves.latest
            && after.saves.restored == Some(save.checkpoint)
            && before.is_some_and(|before| before.saves.restored != after.saves.restored)
        {
            details.push(Detail::Restored {
                taken_at: save.taken_at,
            });
        }

        if let Some(sleep) = &after.sleep
            && before.is_some_and(|before| before.sleep.is_none())
        {
            details.push(Detail::Asleep {
                reason: sleep.reason,
            });
        }

        match (
            before.and_then(|before| before.stalled_since),
            after.stalled_since,
        ) {
            (None, Some(_)) => details.push(Detail::Stalled),
            (Some(stalled_since), None) if after.sleep.is_none() => {
                details.push(Detail::Resumed { stalled_since });
            }
            _ => {}
        }

        // How the application ended, once, when the instance stops or fails.
        if before.is_none_or(|before| before.observed != after.observed) {
            let reason = match &after.observed {
                ObservedState::Stopped {
                    outcome: Some(outcome),
                } => Some(format!("ended with {outcome}")),
                ObservedState::Failed { .. } | ObservedState::Interrupted { .. } => {
                    Some(after.observed.to_string())
                }
                _ => None,
            };
            if let Some(reason) = reason {
                details.push(Detail::Reason { reason });
            }
        }
        details
    }
}

fn live_name(instance: &Instance) -> Option<&str> {
    (instance.observed != ObservedState::Removed && instance.replaced_by.is_none())
        .then_some(instance.spec.name.as_str())
}

pub(crate) fn insert_instance(
    connection: &Connection,
    request: RequestId,
    instance: &Instance,
    now: UnixMillis,
) -> Result<()> {
    records::execute(
        connection,
        INSERT_INSTANCE,
        params![
            instance.id,
            live_name(instance),
            request,
            instance.worker,
            instance.attempt,
            records::encode(instance)?,
            instance.project
        ],
    )?;
    events::record(connection, None, instance, now)
}

pub(crate) fn update_instance(
    connection: &Connection,
    instance: &Instance,
    now: UnixMillis,
) -> Result<()> {
    let before: Option<Instance> = named::get_id(connection, &instance.id)?;
    if before.as_ref() == Some(instance) {
        return Ok(());
    }

    records::update(
        connection,
        UPDATE_INSTANCE,
        params![
            instance.id,
            live_name(instance),
            instance.worker,
            instance.attempt,
            records::encode(instance)?
        ],
        Resource::Instance,
        instance.id,
    )?;
    events::record(connection, before.as_ref(), instance, now)
}

pub(crate) fn insert_operation(connection: &Connection, operation: &Operation) -> Result<()> {
    records::execute(
        connection,
        INSERT_OPERATION,
        params![
            operation.id,
            operation.request_id,
            operation.instance,
            records::encode(operation)?
        ],
    )?;
    Ok(())
}

pub(crate) fn update_operation(connection: &Connection, operation: &Operation) -> Result<()> {
    records::update(
        connection,
        UPDATE_OPERATION,
        params![operation.id, records::encode(operation)?],
        Resource::Operation,
        operation.id,
    )
}

fn save_completion(
    connection: &Connection,
    instance: &mut Instance,
    application: &RetainedLog,
    serial: &RetainedLog,
    now: UnixMillis,
) -> Result<()> {
    for log in [application, serial] {
        log.validate()?;
    }

    let entry = kept_logs::entry(connection, [application, serial])?;
    instance.completion = Some(Completion {
        attempt: Attempt {
            id: instance.attempt,
            instance: instance.id,
            observed: instance.observed.clone(),
        },
        application_end: application.end,
        serial_end: serial.end,
    });
    records::execute(
        connection,
        INSERT_COMPLETION_LOG,
        params![
            instance.id,
            &application.bytes,
            &serial.bytes,
            instance.project,
            entry.position,
            entry.bytes
        ],
    )?;
    kept_logs::trim(connection, instance.project)?;
    update_instance(connection, instance, now)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Capture {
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
                    && instance.observed.ended()
            }
        }
    }
}

pub(crate) enum CreationLookup<'a> {
    Resolved(&'a InstanceSpec),

    // A fork, which mounts its own copies of the volumes the spec names.
    Forked(&'a InstanceSpec),

    Named(&'a RunSpec),
}

// A creation another project made under the request ID is reported as a
// different input, so a replay never returns or confirms another project's
// instance.
pub(crate) fn get_creation(
    connection: &Connection,
    scope: Scope,
    request: RequestId,
    input: CreationLookup<'_>,
) -> Result<Option<Creation>> {
    let visible = |project: ProjectId| projects::visible(connection, scope, project);
    if let Some(intent) = get_intent(connection, request)? {
        let matches = match &input {
            CreationLookup::Named(run) => *run == &intent.run,
            CreationLookup::Resolved(_) | CreationLookup::Forked(_) => false,
        };
        if !matches || !visible(intent.project)? {
            return Err(receipts::reused());
        }
    }

    let Some(old) = get_created(connection, request)? else {
        return Ok(None);
    };
    let matches = match (&old.creation_input, input) {
        (None, CreationLookup::Resolved(spec)) => {
            let mut expected = spec.clone();
            expected.adopt_changes(&old.spec);
            old.spec == expected
        }
        (None, CreationLookup::Forked(spec)) => {
            old.spec.name == spec.name && old.spec.check_restorable_as(spec).is_ok()
        }
        (Some(original), CreationLookup::Named(input)) => original == input,
        (None, CreationLookup::Named(_))
        | (Some(_), CreationLookup::Resolved(_) | CreationLookup::Forked(_)) => false,
    };
    if !matches || !visible(old.project)? {
        return Err(receipts::reused());
    }

    Ok(Some(Creation {
        instance: old,
        operation: find_operation_for_request(connection, request)?,
    }))
}

pub(crate) fn get_intent(connection: &Connection, request: RequestId) -> Result<Option<RunIntent>> {
    records::get(connection, RUN_INTENT_BY_REQUEST, [request])
}

pub(crate) fn get(connection: &Connection, id: InstanceId) -> Result<Option<Instance>> {
    named::get_id::<Instance>(connection, &id)
}

// The instance that a request created, also once it is removed.
pub(crate) fn get_created(connection: &Connection, request: RequestId) -> Result<Option<Instance>> {
    records::get(connection, INSTANCE_BY_REQUEST, [request])
}

pub(crate) fn find(connection: &Connection, id: InstanceId) -> Result<Instance> {
    named::find_id::<Instance>(connection, &id)
}

// Cancels a run that has not created its instance yet, if the request made one.
pub(crate) fn cancel_intent(
    connection: &Connection,
    request: RequestId,
    now: UnixMillis,
) -> Result<()> {
    if let Some(mut intent) = get_intent(connection, request)?
        && matches!(intent.state, run::State::Pending { .. })
    {
        intent.state = run::State::Cancelled;
        update_intent(connection, &intent, now)?;
    }
    Ok(())
}

pub(crate) fn update_intent(
    connection: &Connection,
    intent: &RunIntent,
    now: UnixMillis,
) -> Result<()> {
    let before = get_intent(connection, intent.request_id)?;
    if before.as_ref() == Some(intent) {
        return Ok(());
    }

    let name = matches!(intent.state, run::State::Pending { .. }).then_some(&intent.run.name);
    records::update(
        connection,
        UPDATE_RUN_INTENT,
        params![intent.request_id, name, records::encode(intent)?],
        Resource::Run,
        intent.request_id,
    )?;
    events::record(connection, before.as_ref(), intent, now)
}

pub(crate) fn list_live(connection: &Connection, scope: Scope) -> Result<Vec<Instance>> {
    records::list(connection, LIST_LIVE_INSTANCES, [scope.glob()])
}

// The attempts that are kept, the current one last.
fn list_attempts(connection: &Connection, instance: Instance) -> Result<Vec<Attempt>> {
    let mut attempts: Vec<Attempt> =
        records::list(connection, LIST_ATTEMPT_HISTORY, [instance.id])?;
    attempts.push(Attempt {
        id: instance.attempt,
        instance: instance.id,
        observed: instance.observed,
    });
    Ok(attempts)
}

impl ControllerStore {
    pub fn bind_copy(
        &mut self,
        request: RequestId,
        instance: InstanceId,
        action: &copy::Action,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        bind_copy_in(&tx, request, instance, action)?;
        tx.commit()
    }

    pub fn find_instance(&self, target: impl Into<Target<InstanceId>>) -> Result<Instance> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn page_instances(&self, after: Option<&str>) -> Result<Page<Instance>> {
        records::page(
            &self.connection,
            PAGE_INSTANCES,
            params![self.scope.glob(), after],
        )
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn list_instances(&self) -> Result<Vec<Instance>> {
        list_live(&self.connection, self.scope)
    }

    // Every project's live instances, for capacity and reference checks that a
    // request must not narrow to its own project.
    pub fn list_all_instances(&self) -> Result<Vec<Instance>> {
        list_live(&self.connection, Scope::All)
    }

    pub fn list_ended_instances(&self) -> Result<Vec<Instance>> {
        records::list(&self.connection, LIST_ENDED_INSTANCES, [])
    }

    pub fn find_operation(&self, id: OperationId) -> Result<Operation> {
        records::find(
            &self.connection,
            OPERATION_IN_SCOPE,
            params![id, self.scope.glob()],
            Resource::Operation,
            id,
        )
    }

    pub fn get_operation_for_request(
        &self,
        request: RequestId,
        instance: InstanceId,
        action: OperationKind,
    ) -> Result<Option<Operation>> {
        if request.is_internal() {
            return Err(StoreError::conflict(
                "request ID belongs to an automatic restart operation",
            ));
        }

        get_operation_for_request(&self.connection, request)?
            .map(|operation| {
                if operation.instance != instance || operation.action != action {
                    return Err(receipts::reused());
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

    pub fn list_attempts(&self, target: impl Into<Target<InstanceId>>) -> Result<Vec<Attempt>> {
        let target = target.into();
        let tx = self.connection.snapshot()?;
        let instance: Instance = named::find_named(&tx, self.scope, &target)?;
        if let Some(completion) = &instance.completion {
            return Ok(vec![completion.attempt.clone()]);
        }

        if matches!(instance.observed, ObservedState::Removed) {
            return Err(StoreError::missing(
                Resource::Instance,
                format!("{target} data has been removed"),
            ));
        }
        list_attempts(&tx, instance)
    }

    pub fn list_execution_attempts(&self, id: InstanceId) -> Result<Vec<Attempt>> {
        let tx = self.connection.snapshot()?;
        list_attempts(&tx, find(&tx, id)?)
    }

    pub fn find_attempt(
        &self,
        target: impl Into<Target<InstanceId>>,
        attempt: AttemptId,
    ) -> Result<Attempt> {
        let target = target.into();
        self.list_attempts(&target)?
            .into_iter()
            .find(|record| record.id == attempt)
            .ok_or_else(|| {
                StoreError::missing(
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
        now: UnixMillis,
    ) -> Result<Operation> {
        self.check_still(id)?;
        let tx = self.connection.write()?;
        let operation =
            request_in_transaction(&tx, self.home, id, request, action, Origin::Operator, now)?;
        tx.commit()?;
        Ok(operation)
    }

    // Removes the instance, which stops first if it runs.
    pub fn remove_instance(
        &mut self,
        id: InstanceId,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<Operation> {
        self.check_still(id)?;
        let tx = self.connection.write()?;
        let operation = remove_in_transaction(&tx, self.home, id, request, Origin::Operator, now)?;
        tx.commit()?;
        Ok(operation)
    }

    // The instances that go once they stopped.
    pub fn list_leaving_instances(&self) -> Result<Vec<Instance>> {
        records::list(&self.connection, LIST_LEAVING_INSTANCES, [])
    }

    pub fn remove_stopped(&mut self, id: InstanceId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let instance = find(&tx, id)?;
        let pending: Vec<Operation> = records::list(&tx, LIST_PENDING_OPERATIONS, [id])?;
        let operation = pending
            .into_iter()
            .find(|operation| operation.action == OperationKind::Remove)
            .ok_or_else(|| StoreError::conflict("the instance is not to be removed"))?;
        resume_accepted(&tx, instance, operation, now)?;
        tx.commit()
    }

    pub(crate) fn begin_auto_remove(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
        now: UnixMillis,
    ) -> Result<bool> {
        self.capture_completion(id, attempt, application, serial, Capture::AutoRemove, now)
    }

    pub(crate) fn capture_completion(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
        capture: Capture,
        now: UnixMillis,
    ) -> Result<bool> {
        let mut instance = find(&self.connection, id)?;
        if !capture.admits(&instance, attempt) {
            return Ok(false);
        }

        let tx = self.connection.write()?;
        save_completion(&tx, &mut instance, application, serial, now)?;
        if capture == Capture::AutoRemove {
            request_in_transaction(
                &tx,
                self.home,
                id,
                RequestId::new(),
                OperationKind::Remove,
                Origin::Operator,
                now,
            )?;
        }

        tx.commit()?;
        Ok(true)
    }

    pub fn get_completion_log(
        &self,
        id: InstanceId,
        stream: LogStream,
    ) -> Result<Option<RetainedLog>> {
        let tx = self.connection.snapshot()?;
        let instance = find(&tx, id)?;
        let Some(completion) = instance.completion else {
            return Ok(None);
        };
        let (end, query) = match stream {
            LogStream::Application => (completion.application_end, APPLICATION_LOG),
            LogStream::Serial => (completion.serial_end, SERIAL_LOG),
        };
        let bytes = records::value::<Vec<u8>>(&tx, query, [id])?.unwrap_or_default();
        let start = end
            .checked_sub(len_u64(bytes.len()))
            .ok_or_else(|| StoreError::corrupt("stored completion log offsets are corrupt"))?;
        let log = RetainedLog { start, end, bytes };
        log.validate()?;
        Ok(Some(log))
    }

    pub fn observe_instance(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        observed: ObservedState,
        now: UnixMillis,
    ) -> Result<bool> {
        let mut instance = self.find_instance(id)?;
        if !instance.accepts_observation(attempt, &observed) {
            return Ok(false);
        }

        let observed = match observed {
            // It was to stop anyway. One that was falling asleep wasn't.
            ObservedState::Interrupted { outcome }
                if instance.desired != DesiredState::Running
                    && !instance.observed.ended()
                    && instance.sleep.is_none() =>
            {
                ObservedState::Stopped { outcome }
            }
            observed => observed,
        };
        let observation = observed.clone();
        let desired = if observed.ended() {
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

        // Its memory is free only now, after a capture that may have taken long.
        if observation.ended()
            && instance.asleep()
            && let Some(sleep) = &mut instance.sleep
        {
            sleep.since = now;
        }

        instance.desired = desired;
        instance.observed = observed;
        let tx = self.connection.write()?;
        if instance.restart.phase == Phase::Disabled && instance.sleep.is_none() {
            watch_ended(&tx, &mut instance)?;
        }

        if observation == ObservedState::Removed {
            records::execute(&tx, DELETE_ATTEMPT_HISTORY, [id])?;
        }

        update_instance(&tx, &instance, now)?;
        settle_operations(&tx, id, attempt, &observation)?;
        tx.commit()?;
        Ok(true)
    }
}

// Has the restart policy decide about an instance that ended without being asked
// to. A replica that did nothing wrong starts again whatever its policy says.
pub(crate) fn watch_ended(connection: &Connection, instance: &mut Instance) -> Result<()> {
    let interrupted_replica = matches!(instance.observed, ObservedState::Interrupted { .. })
        && workloads::get_owner(connection, instance.id)?.is_some_and(|owner| owner.job.is_none());
    instance.restart.phase = if interrupted_replica {
        Phase::Watching {
            running_since: None,
        }
    } else {
        Phase::initial(instance.spec.restart)
    };
    Ok(())
}

fn settle_operations(
    connection: &Connection,
    id: InstanceId,
    attempt: AttemptId,
    observation: &ObservedState,
) -> Result<()> {
    let pending: Vec<Operation> = records::list(connection, LIST_PENDING_OPERATIONS, [id])?;
    for mut operation in pending {
        if !concerns(&operation, attempt) {
            continue;
        }

        if let Some(state) = settled_state(operation.action, observation) {
            operation.state = state;
            update_operation(connection, &operation)?;
        }
    }
    Ok(())
}

fn settles_any(
    connection: &Connection,
    id: InstanceId,
    attempt: AttemptId,
    observation: &ObservedState,
) -> Result<bool> {
    let pending: Vec<Operation> = records::list(connection, LIST_PENDING_OPERATIONS, [id])?;
    Ok(pending.into_iter().any(|operation| {
        concerns(&operation, attempt) && settled_state(operation.action, observation).is_some()
    }))
}

// A start that waits for its instance to stop has no attempt yet, and what
// happens to the one that stops doesn't settle it.
fn concerns(operation: &Operation, attempt: AttemptId) -> bool {
    match operation.attempt {
        Some(selected) => selected == attempt,
        None => operation.action == OperationKind::Remove,
    }
}

fn settled_state(action: OperationKind, observation: &ObservedState) -> Option<OperationState> {
    match (action, observation) {
        (
            OperationKind::Create | OperationKind::Start,
            ObservedState::Failed {
                reason, category, ..
            },
        ) => Some(OperationState::Failed {
            category: *category,
            reason: reason.clone(),
        }),
        (
            OperationKind::Create | OperationKind::Start,
            ObservedState::Stopped { outcome: None },
        ) => Some(OperationState::Failed {
            category: None,
            reason: "execution stopped before application launch could be confirmed".to_owned(),
        }),
        (
            OperationKind::Create | OperationKind::Start,
            interrupted @ ObservedState::Interrupted { outcome: None },
        ) => Some(OperationState::Failed {
            category: None,
            reason: interrupted.to_string(),
        }),
        (
            OperationKind::Create | OperationKind::Start,
            ObservedState::Running { .. }
            | ObservedState::Stopped { outcome: Some(_) }
            | ObservedState::Interrupted { outcome: Some(_) },
        )
        | (
            OperationKind::Stop,
            ObservedState::Stopped { .. }
            | ObservedState::Failed { .. }
            | ObservedState::Interrupted { .. },
        )
        | (OperationKind::Remove, ObservedState::Removed) => Some(OperationState::Complete),
        _ => None,
    }
}

pub(crate) fn request_in_transaction(
    connection: &Connection,
    home: Option<ProjectId>,
    id: InstanceId,
    request: RequestId,
    action: OperationKind,
    origin: Origin<'_>,
    now: UnixMillis,
) -> Result<Operation> {
    check_request(request, action, origin)?;
    if let Some(old) = replayed_operation(connection, id, request, action, origin)? {
        return Ok(old);
    }

    if get_intent(connection, request)?.is_some() {
        return Err(receipts::reused());
    }

    if matches!(origin, Origin::Operator) {
        pools::access(connection, id, PoolAccess::Lifecycle)?;
    }

    let mut instance = find(connection, id)?;
    // A capture, a move, and a restore are for going on; anything else starts
    // the sandbox afresh or ends it.
    if action == OperationKind::Remove || !matches!(origin, Origin::Rollout) {
        saves::discard(connection, &mut instance)?;
    } else {
        saves::give_way(connection, &mut instance)?;
    }

    admit_owners(connection, &instance, action, origin)?;
    admit_execution(connection, home, &instance, action, origin)?;
    let stopped = check_lifecycle(&instance, action)?;
    if action == OperationKind::Start {
        begin_attempt(connection, &mut instance, origin, stopped, now)?;
    }

    let operation = Operation {
        source: origin.source(),
        id: OperationId::new(),
        request_id: request,
        instance: id,
        attempt: Some(instance.attempt),
        action,
        state: if action == OperationKind::Stop && stopped {
            OperationState::Complete
        } else {
            OperationState::Pending
        },
    };
    apply_operation(connection, &mut instance, &operation, origin, now)?;
    update_instance(connection, &instance, now)?;
    insert_operation(connection, &operation)?;
    Ok(operation)
}

// Accepts an operation on an instance that has to stop first, and stops it. The
// operation has no attempt until `resume_accepted` carries it out.
pub(crate) fn accept_after_stop(
    connection: &Connection,
    home: Option<ProjectId>,
    mut instance: Instance,
    request: RequestId,
    action: OperationKind,
    origin: Origin<'_>,
    now: UnixMillis,
) -> Result<Operation> {
    let id = instance.id;
    check_request(request, action, origin)?;
    if matches!(origin, Origin::Operator) {
        pools::access(connection, id, PoolAccess::Lifecycle)?;
    }

    let reason = match action {
        OperationKind::Remove => StopsFor::Remove,
        _ => StopsFor::Restore,
    };
    if instance.stops_for.is_some_and(|other| other != reason) {
        return Err(StoreError::conflict(
            "the sandbox is being removed or restored already",
        ));
    }

    check_checkpoints(connection, id, action)?;
    admit_execution(connection, home, &instance, action, origin)?;
    instance.stops_for = Some(reason);
    update_instance(connection, &instance, now)?;
    let operation = Operation {
        source: origin.source(),
        id: OperationId::new(),
        request_id: request,
        instance: id,
        attempt: None,
        action,
        state: OperationState::Pending,
    };
    insert_operation(connection, &operation)?;
    if instance.desired != DesiredState::Stopped {
        request_in_transaction(
            connection,
            home,
            id,
            RequestId::derived(request, "stop"),
            OperationKind::Stop,
            Origin::Rollout,
            now,
        )?;
    }
    Ok(operation)
}

// Carries out an accepted operation of an instance that has stopped.
pub(crate) fn resume_accepted(
    connection: &Connection,
    mut instance: Instance,
    mut operation: Operation,
    now: UnixMillis,
) -> Result<Instance> {
    let action = operation.action;
    let origin = if operation.source.is_operator() {
        Origin::Operator
    } else {
        Origin::Rollout
    };
    if action == OperationKind::Remove {
        admit_owners(connection, &instance, action, origin)?;
    }

    // The quota counted it all along.
    admit_execution(connection, None, &instance, action, origin)?;
    instance.stops_for = None;
    saves::discard(connection, &mut instance)?;
    let stopped = check_lifecycle(&instance, action)?;
    if action == OperationKind::Start {
        begin_attempt(connection, &mut instance, origin, stopped, now)?;
    }

    operation.attempt = Some(instance.attempt);
    apply_operation(connection, &mut instance, &operation, origin, now)?;
    update_instance(connection, &instance, now)?;
    update_operation(connection, &operation)?;
    Ok(instance)
}

pub(crate) fn remove_in_transaction(
    connection: &Connection,
    home: Option<ProjectId>,
    id: InstanceId,
    request: RequestId,
    origin: Origin<'_>,
    now: UnixMillis,
) -> Result<Operation> {
    let action = OperationKind::Remove;
    if let Some(old) = replayed_operation(connection, id, request, action, origin)? {
        return Ok(old);
    }

    let instance = find(connection, id)?;
    if instance.observed.ended() || instance.desired == DesiredState::Absent {
        request_in_transaction(connection, home, id, request, action, origin, now)
    } else {
        accept_after_stop(connection, home, instance, request, action, origin, now)
    }
}

fn check_request(request: RequestId, action: OperationKind, origin: Origin<'_>) -> Result<()> {
    if action == OperationKind::Create {
        return Err(StoreError::conflict(
            "use create with an instance specification",
        ));
    }

    if matches!(origin, Origin::Operator) && request.is_internal() {
        return Err(StoreError::conflict(
            "request ID belongs to an automatic restart operation",
        ));
    }
    Ok(())
}

pub(crate) fn find_operation(connection: &Connection, id: OperationId) -> Result<Operation> {
    records::find(connection, OPERATION_BY_ID, [id], Resource::Operation, id)
}

pub(crate) fn get_operation_for_request(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<Operation>> {
    records::get(connection, OPERATION_BY_REQUEST, [request])
}

pub(crate) fn find_operation_for_request(
    connection: &Connection,
    request: RequestId,
) -> Result<Operation> {
    records::find(
        connection,
        OPERATION_BY_REQUEST,
        [request],
        Resource::Operation,
        request,
    )
}

fn replayed_operation(
    connection: &Connection,
    id: InstanceId,
    request: RequestId,
    action: OperationKind,
    origin: Origin<'_>,
) -> Result<Option<Operation>> {
    let Some(old) = get_operation_for_request(connection, request)? else {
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
        Err(receipts::reused())
    }
}

fn check_checkpoints(connection: &Connection, id: InstanceId, action: OperationKind) -> Result<()> {
    if checkpoints::operation_busy(connection, id)? {
        return Err(StoreError::conflict(
            "instance is owned by an active checkpoint capture",
        ));
    }

    if action == OperationKind::Remove && checkpoints::pins_instance(connection, id)? {
        return Err(StoreError::conflict(
            "remove retained checkpoints before removing their instance",
        ));
    }
    Ok(())
}

fn admit_owners(
    connection: &Connection,
    instance: &Instance,
    action: OperationKind,
    origin: Origin<'_>,
) -> Result<()> {
    let id = instance.id;
    check_checkpoints(connection, id, action)?;
    if action == OperationKind::Remove {
        checkpoints::drop_failed(connection, id)?;
        workspaces::instance_removing(connection, id)?;
    }

    if instance.job_group.is_some()
        && matches!(origin, Origin::Operator)
        && match action {
            OperationKind::Stop => {
                instance.desired == DesiredState::Absent
                    || instance.desired == DesiredState::Stopped
                        && !jobs::needs_operator_stop(connection, instance)?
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
    connection: &Connection,
    home: Option<ProjectId>,
    instance: &Instance,
    action: OperationKind,
    origin: Origin<'_>,
) -> Result<()> {
    let id = instance.id;
    if action == OperationKind::Start && matches!(origin, Origin::Operator) {
        placement::admit_node(connection, instance.worker)?;
    }

    if matches!(action, OperationKind::Start | OperationKind::Remove)
        && management::busy(connection, id)?
    {
        return Err(StoreError::busy(
            "instance disk is reserved by a management operation",
        ));
    }

    if action != OperationKind::Start {
        return Ok(());
    }

    if !matches!(origin, Origin::Job { .. })
        && workloads::get_owner(connection, id)?.is_some_and(|workload| workload.job.is_some())
    {
        return Err(StoreError::conflict(
            "finite job instances require workload retry; direct start would bypass run results and retry budgets",
        ));
    }

    if workloads::get_owner(connection, id)?
        .is_some_and(|workload| !workload_admits_start(&workload, id))
    {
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
        && !quota::is_child_instance(connection, instance.id)?
    {
        quota::admit(
            connection,
            home,
            instance.project,
            &quota::started(&instance.spec),
        )?;
    }
    Ok(())
}

fn workload_admits_start(workload: &Workload, id: InstanceId) -> bool {
    workload.state == Lifecycle::Active
        && workload.replicas.iter().any(|replica| {
            matches!(replica.state, State::Bound { instance: current } if current == id)
                && !replica.active_rollout().is_some_and(|rollout| {
                    rollout.settings.strategy == UpdateStrategy::StopBeforeStart
                })
        })
}

fn check_lifecycle(instance: &Instance, action: OperationKind) -> Result<bool> {
    let stopped = instance.observed.ended();
    if instance.desired == DesiredState::Absent {
        return Err(StoreError::conflict(
            "instance removal is already in progress or complete",
        ));
    }

    if action == OperationKind::Start && instance.stops_for.is_some() {
        return Err(StoreError::conflict(
            "the sandbox is being removed or restored",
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
    connection: &Connection,
    instance: &mut Instance,
    origin: Origin<'_>,
    stopped: bool,
    now: UnixMillis,
) -> Result<()> {
    let id = instance.id;
    if retention::history_count(connection, id)? >= HISTORY_CAPACITY {
        return Err(StoreError::busy(
            "attempt history collection is pending; stop and removal remain available",
        ));
    }

    let unknown_recovery = matches!(origin, Origin::Policy { .. })
        && instance.spec.restart == Policy::UnlessStopped
        && matches!(instance.observed, ObservedState::Unknown { .. });
    if !unknown_recovery && (!stopped || instance.desired != DesiredState::Stopped) {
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

    // The worker has no disk and no files of an attempt that ended elsewhere.
    if instance.arrived {
        instance.arrived = false;
    } else {
        records::execute(
            connection,
            INSERT_ATTEMPT_HISTORY,
            params![previous.id, id, records::encode(&previous)?],
        )?;
        if !restart::unallocated_admission(instance) {
            instance.previous_attempt = Some(instance.attempt);
        }
    }

    instance.attempt = AttemptId::new();
    instance.handover = None;
    instance.stops_for = None;
    instance.stalled_since = None;
    // A wake goes on with the lifetime of the run that fell asleep.
    if instance.sleep.is_none() {
        instance.lifetime_ends_at = lifetime_ends_at(&instance.spec, now);
        instance.runs_since = now;
    }

    instance.startup_workspaces = workspaces::startup_mounts(connection, id)?;
    instance.observed = ObservedState::Pending {
        stage: StartupStage::Admission,
        reason: None,
    };
    match origin {
        Origin::Operator | Origin::Rollout | Origin::Job { .. } => {
            instance.restart.consecutive = 0;
        }
        Origin::Policy { .. } => {
            instance.restart.restarts = instance.restart.restarts.saturating_add(1);
        }
    }

    instance.restart.phase = Phase::initial(instance.spec.restart);
    Ok(())
}

fn apply_operation(
    connection: &Connection,
    instance: &mut Instance,
    operation: &Operation,
    origin: Origin<'_>,
    now: UnixMillis,
) -> Result<()> {
    let action = operation.action;
    instance.operation = operation.id;
    instance.desired = match action {
        OperationKind::Remove => DesiredState::Absent,
        OperationKind::Start => DesiredState::Running,
        OperationKind::Stop | OperationKind::Create => DesiredState::Stopped,
    };
    if action == OperationKind::Remove {
        jobs::instance_removing(connection, instance, now)?;
        instance.stops_for = None;
        instance.observed = ObservedState::Deleting;
    }

    if matches!(origin, Origin::Operator | Origin::Rollout)
        && matches!(action, OperationKind::Stop | OperationKind::Remove)
        && instance.restart.phase != Phase::Disabled
    {
        instance.restart.phase = Phase::Suspended;
    }

    // From here on it is down because somebody wants it to be.
    if action == OperationKind::Stop
        && let ObservedState::Interrupted { outcome } = instance.observed
    {
        instance.observed = ObservedState::Stopped { outcome };
    }
    Ok(())
}

pub(crate) fn bind_copy_in(
    connection: &Connection,
    request: RequestId,
    instance: InstanceId,
    action: &copy::Action,
) -> Result<()> {
    let old: Option<(InstanceId, String)> =
        records::row(connection, COPY_REQUEST_BY_REQUEST, [request], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    if let Some((target, original)) = old {
        if target != instance {
            return Err(StoreError::conflict(
                "copy request ID was already bound to a different instance; name reuse cannot retarget an upload",
            ));
        }

        let original: copy::Action = records::decode(&original)?;
        if original != *action {
            return Err(StoreError::conflict(
                "copy request ID was already bound to different contents or destination",
            ));
        }
        return Ok(());
    }

    records::ensure_capacity(
        connection,
        COUNT_COPY_REQUESTS_BY_INSTANCE,
        [instance],
        len_u64(copy::MAX_HISTORY),
        || {
            StoreError::quota_exceeded(
                "copy request history limit reached for this instance; existing receipts remain available",
            )
        },
    )?;
    records::execute(
        connection,
        INSERT_COPY_REQUEST,
        params![request, instance, records::encode(action)?],
    )?;

    Ok(())
}

// A run's lifetime counts from when its attempt is asked to start.
pub(crate) fn lifetime_ends_at(spec: &InstanceSpec, now: UnixMillis) -> Option<UnixMillis> {
    spec.lifetime_ms.map(|lifetime| now.after(lifetime))
}

#[cfg(test)]
mod tests;
