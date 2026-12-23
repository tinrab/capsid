use std::collections::BTreeSet;

use capsid_core::{len_u64, millis, units::SECOND_MS};
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, CallId, FunctionId, Instance, ProjectId, RequestId,
    access::Principal,
    function::{
        Call, CallState, Content, Counts, DEFAULT_KEEP_MS, EXPIRED_RETENTION_MS, Function,
        MAX_LOSSES, MAX_START_FAILURES, MAX_UNFINISHED_CALLS, NewCall, Next, Outcome, Pace,
        Parameters, Place, Report, Revision, Runner, RunnerState, Stored, StreamRequest,
        SubmitRequest, Submitted, Verdict, Work,
    },
    metrics::Times,
    profile::Terms,
    project::{Measure, queue_refusal, queue_share},
    time::{RetryPolicy, UnixMillis},
    usage::{MILLI, Meter},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore,
        functions::{ensure_active, find, find_callable, retire, revision, runners, steps, update},
        measures::{Counted, Counter},
        metering::{Ledger, Owner},
        projects::{quota, terms_for},
    },
    scope::{Scope, in_projects, in_scope},
};

// The runner ends a call at its timeout if it can, and takes only that call with
// it. This is how much longer it may take to say so.
const TIMEOUT_MARGIN_MS: u64 = 2 * SECOND_MS;

const RETRY: RetryPolicy = RetryPolicy {
    initial_ms: 100,
    max_ms: 30_000,
};

// A call in scope: of a function there, or sent from there.
const CALL_BY_ID: &str = concat!(
    "
    SELECT record FROM function_calls
    WHERE id = ?1
        AND (",
    in_scope!("?2"),
    " OR ",
    in_projects!("json_extract(record, '$.from')", "?2"),
    ")"
);

const INSERT_CALL: &str = "
    INSERT INTO function_calls
        (id, function, project, revision, position, state, due_at, input, record, batch, parameters)
    VALUES (?1, ?2, ?3, ?4, (SELECT COALESCE(MAX(position), 0) + 1 FROM function_calls),
        'queued', 0, ?5, ?6, ?7, ?8)";

const UPDATE_CALL: &str = "
    UPDATE function_calls
    SET state = ?2, due_at = ?3, runner = ?4, input = ?5, result = ?6, record = ?7
    WHERE id = ?1";

const COUNT_UNFINISHED_CALLS: &str = "
    SELECT COALESCE(SUM(state = 'queued'), 0), COALESCE(SUM(state = 'running'), 0)
    FROM function_calls WHERE function = ?1 AND state IN ('queued', 'running')";

const LIST_QUEUED_GROUPS: &str = "
    SELECT revision, parameters, COUNT(*),
        MIN(MAX(due_at, json_extract(record, '$.submitted_at')))
    FROM function_calls
    WHERE function = ?1 AND state = 'queued' AND due_at <= ?2
    GROUP BY revision, parameters
    ORDER BY revision, MIN(position)";

const COUNT_AWAITED_CALLS: &str = "
    SELECT COUNT(*) FROM function_calls
    WHERE function = ?1 AND state = 'queued' AND revision = ?2 AND parameters = ?4
        AND batch = 0 AND due_at <= ?3";

const COUNT_RUNNING_CALLS: &str = "
    SELECT COUNT(*) FROM function_calls
    WHERE function = ?1 AND state = 'running' AND revision = ?2 AND parameters = ?3";

const COUNT_UNFINISHED_CALLS_FROM: &str = "
    SELECT COUNT(*) FROM function_calls
    WHERE project = ?1 AND state IN ('queued', 'running')
        AND json_extract(record, '$.from') = ?2";

const COUNT_UNFINISHED_CALLS_IN_SCOPE: &str = concat!(
    "
    SELECT COUNT(*) FROM function_calls
    WHERE state IN ('queued', 'running')
        AND (",
    in_scope!("?1"),
    ")"
);

const NEXT_CALL: &str = "
    SELECT record FROM function_calls
    WHERE function = ?1 AND state = 'queued' AND revision = ?2 AND parameters = ?4 AND due_at <= ?3
    ORDER BY batch, position LIMIT 1";

const LIST_CALLS_ON_RUNNER: &str =
    "SELECT record FROM function_calls WHERE runner = ?1 ORDER BY position";

const LIST_UNFINISHED_CALLS: &str = "
    SELECT record FROM function_calls
    WHERE function = ?1 AND state IN ('queued', 'running') ORDER BY position";

const LIST_SCHEDULED_CALLS: &str = "
    SELECT record FROM function_calls
    WHERE function = ?1 AND state IN ('queued', 'running')
        AND json_extract(record, '$.scheduled') = 1";

const MAX_LATEST_CALLS: u32 = 100;

const LIST_LATEST_CALLS: &str = "
    SELECT record FROM function_calls WHERE function = ?1 ORDER BY position DESC LIMIT ?2";

const LIST_TIMED_OUT_CALLS: &str = "
    SELECT record FROM function_calls WHERE function = ?1 AND state = 'running' AND due_at <= ?2";

const LIST_EXPIRED_CALLS: &str = "
    SELECT record FROM function_calls WHERE state = 'finished' AND due_at <= ?1 LIMIT ?2";

// What one pass expires, so that its transaction stays short.
const MAX_EXPIRED_CALLS: usize = 500;

const DELETE_EXPIRED_CALLS: &str =
    "DELETE FROM function_calls WHERE state = 'expired' AND due_at <= ?1";

const DELETE_CALL: &str = "DELETE FROM function_calls WHERE id = ?1";

const LIST_FILES: &str = "
    SELECT input FROM function_calls WHERE input IS NOT NULL
    UNION
    SELECT result FROM function_calls WHERE result IS NOT NULL";

// Why an attempt at a call ended without a word from its runner.
#[derive(Debug, Clone)]
pub enum Interruption {
    // The sandbox went away through no fault of the function.
    Lost(String),

    Crashed(String),

    TimedOut,
}

fn find_call(connection: &Connection, scope: Scope, id: CallId) -> Result<Call> {
    records::find(
        connection,
        CALL_BY_ID,
        params![id, scope.glob()],
        Resource::Call,
        id,
    )
}

pub(crate) fn find_any(connection: &Connection, id: CallId) -> Result<Call> {
    find_call(connection, Scope::All, id)
}

// The time an attempt at the call may take.
pub(crate) fn timeout_ms(connection: &Connection, call: &Call) -> Result<u64> {
    Ok(revision(connection, call.function, call.revision)?
        .spec
        .timeout_ms)
}

// The files that hold a value, with spaces between them.
pub(crate) fn files(stored: &Stored) -> Option<String> {
    match &stored.content {
        Content::Inline(_) => None,
        Content::File(digest) => Some(digest.to_string()),
        Content::Parts(parts) => {
            let parts: Vec<String> = parts.iter().map(ToString::to_string).collect();
            Some(parts.join(" "))
        }
    }
}

fn parts(stored: &Stored) -> usize {
    match &stored.content {
        Content::Inline(_) | Content::File(_) => 0,
        Content::Parts(parts) => parts.len(),
    }
}

pub(crate) fn update_call(connection: &Connection, call: &Call, timeout_ms: u64) -> Result<()> {
    let (due, runner, result) = match &call.state {
        CallState::Queued { not_before } => (not_before.unwrap_or_default(), None, None),
        CallState::Running { started_at } => (
            started_at.after(timeout_ms).after(TIMEOUT_MARGIN_MS),
            call.place.map(|place| place.attempt),
            None,
        ),
        CallState::Finished {
            finished_at,
            outcome,
        } => (
            finished_at.after(call.keep_ms),
            None,
            outcome.payload().and_then(files),
        ),
        CallState::Expired { expired_at } => (expired_at.after(EXPIRED_RETENTION_MS), None, None),
    };
    records::update(
        connection,
        UPDATE_CALL,
        params![
            call.id,
            call.state.kind().as_str(),
            due,
            runner,
            call.input.as_ref().and_then(files),
            result,
            records::encode(call)?
        ],
        Resource::Call,
        call.id,
    )
}

fn counted(connection: &Connection, function: FunctionId, project: ProjectId) -> Counted<'_> {
    Counted {
        connection,
        project,
        object: function.to_string(),
    }
}

fn finish(
    connection: &Connection,
    mut call: Call,
    outcome: Outcome,
    now: UnixMillis,
) -> Result<()> {
    let counted = counted(connection, call.function, call.project);
    counted.add(Counter::Calls, outcome.kind().as_str(), 1)?;
    if let CallState::Running { started_at } = call.state {
        let took = Times::of(now.duration_since(started_at));
        counted.add_times(Counter::CallTimes, &took)?;
    }

    call.input = None;
    call.state = CallState::Finished {
        finished_at: now,
        outcome,
    };
    update_call(connection, &call, 0)
}

fn requeue(connection: &Connection, mut call: Call, now: UnixMillis) -> Result<()> {
    let attempts = u32::from(call.errors) + u32::from(call.losses);
    call.state = CallState::Queued {
        not_before: Some(now.after(RETRY.delay_ms(attempts.max(1)))),
    };
    update_call(connection, &call, 0)
}

// What a caller that reads a stream finds.
pub enum Followed {
    Waiting,

    Running(Place),

    // Without a call, its result expired.
    Ended(Option<Box<Call>>),
}

// The calls and sandboxes that belong together.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Group {
    pub revision: u32,

    pub parameters: Parameters,
}

// The calls of one group that wait for a sandbox.
#[derive(Clone, Copy, Default)]
pub(crate) struct Queue {
    pub calls: usize,

    // When the first of them could have started.
    pub since: Option<UnixMillis>,
}

// Who sends a call.
pub(crate) enum Sender {
    Schedule,

    Caller {
        caller: Option<Principal>,
        from: ProjectId,
        batch: bool,
    },
}

// Whose calls a reader may see: a caller without `function.output` sees only
// the ones it sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Readable {
    All,

    From(ProjectId),

    Own(Principal),
}

impl Readable {
    pub(crate) fn includes(&self, call: &Call) -> bool {
        match self {
            Self::All => true,
            Self::From(project) => call.from == *project,
            Self::Own(principal) => call.caller.as_ref() == Some(principal),
        }
    }
}

pub(crate) fn insert_call(
    connection: &Connection,
    function: &Function,
    new: &NewCall<Stored>,
    keep_ms: Option<u64>,
    sender: &Sender,
    now: UnixMillis,
) -> Result<()> {
    let call = Call {
        id: new.id,
        project: function.project,
        function: function.id,
        function_name: function.name.clone(),
        revision: function.revision,
        submitted_at: now,
        keep_ms: keep_ms.unwrap_or(DEFAULT_KEEP_MS),
        caller: match sender {
            Sender::Caller { caller, .. } => caller.clone(),
            Sender::Schedule => None,
        },
        from: match sender {
            Sender::Caller { from, .. } => *from,
            Sender::Schedule => function.project,
        },
        scheduled: matches!(sender, Sender::Schedule),
        parameters: new.parameters.clone(),
        stream: new.stream,
        read: false,
        state: CallState::Queued { not_before: None },
        errors: 0,
        losses: 0,
        place: None,
        waiting: None,
        input: Some(new.input.clone()),
    };
    records::execute(
        connection,
        INSERT_CALL,
        params![
            call.id,
            call.function,
            call.project,
            call.revision,
            files(&new.input),
            records::encode(&call)?,
            !matches!(sender, Sender::Caller { batch: false, .. }),
            records::encode(&call.parameters)?
        ],
    )?;
    Ok(())
}

pub(crate) fn counts(connection: &Connection, function: FunctionId) -> Result<Counts> {
    let (queued, running) =
        records::one_row(connection, COUNT_UNFINISHED_CALLS, [function], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    Ok(Counts {
        queued,
        running,
        ..Counts::default()
    })
}

// The calls that may start now, by the sandboxes they need, the oldest first.
pub(crate) fn queued(
    connection: &Connection,
    function: FunctionId,
    now: UnixMillis,
) -> Result<Vec<(Group, Queue)>> {
    let rows = records::rows(
        connection,
        LIST_QUEUED_GROUPS,
        params![function, now],
        |row| {
            let queue = Queue {
                calls: row.get(2)?,
                since: row.get(3)?,
            };
            Ok((row.get(0)?, row.get::<_, String>(1)?, queue))
        },
    )?;
    rows.into_iter()
        .map(|(revision, parameters, queue)| {
            let parameters = records::decode(&parameters)?;
            Ok((
                Group {
                    revision,
                    parameters,
                },
                queue,
            ))
        })
        .collect()
}

// The queued calls that someone waits for.
pub(crate) fn awaited(
    connection: &Connection,
    function: FunctionId,
    group: &Group,
    now: UnixMillis,
) -> Result<usize> {
    let parameters = records::encode(&group.parameters)?;
    records::one(
        connection,
        COUNT_AWAITED_CALLS,
        params![function, group.revision, now, parameters],
    )
}

pub(crate) fn running(
    connection: &Connection,
    function: FunctionId,
    group: &Group,
) -> Result<usize> {
    let parameters = records::encode(&group.parameters)?;
    records::one(
        connection,
        COUNT_RUNNING_CALLS,
        params![function, group.revision, parameters],
    )
}

pub(crate) fn latest(connection: &Connection, function: FunctionId) -> Result<Vec<Call>> {
    records::list(
        connection,
        LIST_LATEST_CALLS,
        params![function, MAX_LATEST_CALLS],
    )
}

pub(crate) fn scheduled(connection: &Connection, function: FunctionId) -> Result<Vec<Call>> {
    records::list(connection, LIST_SCHEDULED_CALLS, [function])
}

// A running call ends with its sandbox, unless that has other calls as well.
pub(crate) fn end(
    connection: &Connection,
    calls: &[Call],
    outcome: &Outcome,
    now: UnixMillis,
) -> Result<()> {
    for call in calls {
        if !call.state.unfinished() {
            continue;
        }

        finish(connection, call.clone(), outcome.clone(), now)?;
        if let (CallState::Running { .. }, Some(place)) = (&call.state, call.place)
            && let Some(runner) = runners::owning_runner(connection, place.instance)?
            && runner.live()
            && on_runner(connection, place.attempt)?.is_empty()
        {
            retire(connection, &runner)?;
        }
    }
    Ok(())
}

pub(crate) fn cancel_all(
    connection: &Connection,
    function: FunctionId,
    now: UnixMillis,
) -> Result<()> {
    let calls: Vec<Call> = records::list(connection, LIST_UNFINISHED_CALLS, [function])?;
    end(connection, &calls, &Outcome::Cancelled, now)
}

fn on_runner(connection: &Connection, attempt: AttemptId) -> Result<Vec<Call>> {
    records::list(connection, LIST_CALLS_ON_RUNNER, [attempt])
}

// A call that the sandbox runs and does not know of, because the answer that
// gave it one was lost.
fn undelivered(
    connection: &Connection,
    attempt: AttemptId,
    holding: &BTreeSet<CallId>,
) -> Result<Option<Call>> {
    Ok(on_runner(connection, attempt)?
        .into_iter()
        .find(|call| !holding.contains(&call.id)))
}

fn next_queued(connection: &Connection, runner: &Runner, now: UnixMillis) -> Result<Option<Call>> {
    let parameters = records::encode(&runner.parameters)?;
    records::get(
        connection,
        NEXT_CALL,
        params![runner.function, runner.revision, now, parameters],
    )
}

// A sandbox that asks for its first call has finished its setup.
fn set_ready(connection: &Connection, runner: &mut Runner, now: UnixMillis) -> Result<()> {
    let mut function = find(connection, runner.function)?;
    runner.state = RunnerState::Idle;
    runner.ready_at = Some(now);
    runner.idle_since = Some(now);
    runners::update(connection, runner)?;
    if let Some(placed) = runner.placed_at {
        let took = now.duration_since(placed);
        counted(connection, function.id, function.project)
            .add_times(Counter::SetupTimes, &Times::of(took))?;
        function.pace.setup_ms = Pace::smooth(function.pace.setup_ms, millis(took));
    }

    function.clear_failures();
    update(connection, &function, now)
}

fn admit(connection: &Connection, project: ProjectId, from: ProjectId, new: u64) -> Result<()> {
    if new == 0 {
        return Ok(());
    }

    // One customer of a shared function leaves room in its queue for others.
    if from != project
        && records::count(
            connection,
            COUNT_UNFINISHED_CALLS_FROM,
            params![project, from],
        )? + new
            > queue_share(queue_share(MAX_UNFINISHED_CALLS))
    {
        return Err(StoreError::busy(
            "the project has as many unfinished calls to shared functions as it may",
        ));
    }

    let held = records::count(
        connection,
        COUNT_UNFINISHED_CALLS_IN_SCOPE,
        [Scope::Project(project).glob()],
    )?;
    let all = records::count(
        connection,
        COUNT_UNFINISHED_CALLS_IN_SCOPE,
        [Scope::All.glob()],
    )?;
    match queue_refusal(
        "queue of function calls",
        MAX_UNFINISHED_CALLS,
        project,
        held + new - 1,
        all + new - 1,
    ) {
        Some(refusal) => Err(StoreError::busy(refusal)),
        None => Ok(()),
    }
}

// Adds accepted calls to the usage of the function, whose project pays.
pub(crate) fn meter_calls(
    connection: &Connection,
    function: &Function,
    calls: u64,
    now: UnixMillis,
) -> Result<()> {
    if calls == 0 {
        return Ok(());
    }

    let tags = &revision(connection, function.id, function.revision)?
        .spec
        .launch
        .tags;
    let (project, name) = (function.project, &function.name);
    let owner = Owner::new(project, "function", function.id, name, tags);
    let mut ledger = Ledger::open(connection)?;
    ledger.add(
        &owner,
        Meter::FunctionCalls.into(),
        now,
        calls.saturating_mul(MILLI),
    )?;
    ledger.write(connection)
}

// Enough open calls to keep every sandbox busy.
fn window(function: &Function, revision: &Revision) -> usize {
    const PER_SLOT: usize = 4;

    const LEAST: usize = 16;

    const MOST: usize = 1000;

    (PER_SLOT * usize::from(function.max_sandboxes) * usize::from(revision.spec.calls_per_sandbox))
        .clamp(LEAST, MOST)
}

// What the runner does once one of its calls ended.
fn release(
    connection: &Connection,
    mut runner: Runner,
    revision: &Revision,
    attempt: AttemptId,
    now: UnixMillis,
) -> Result<()> {
    if !runner.live() || !on_runner(connection, attempt)?.is_empty() {
        return Ok(());
    }

    if !revision.spec.reuse {
        return retire(connection, &runner);
    }

    runner.state = RunnerState::Idle;
    runner.idle_since = Some(now);
    runners::update(connection, &runner)
}

// Whether the function takes calls from the project at all.
fn callable(
    connection: &Connection,
    home: Option<ProjectId>,
    function: &Function,
    from: ProjectId,
) -> Result<Terms> {
    quota::check_starts(connection, function.project)?;
    let terms = terms_for(connection, function.project, home)?;
    quota::check_budgets(connection, &terms, Measure::drawn_by_calls)?;
    if from != function.project {
        quota::check_starts(connection, from)?;
    }
    Ok(terms)
}

impl ControllerStore {
    // Whether a part of a large input may come, before the call that names it.
    pub fn admit_part(&self, target: impl Into<Target<FunctionId>>) -> Result<()> {
        let tx = self.connection.snapshot()?;
        let function = find_callable(&tx, self.scope, target)?;
        let from = self.scope.project().unwrap_or(function.project);
        let terms = callable(&tx, self.home, &function, from)?;
        terms.check_function_value(1)?;
        admit(&tx, function.project, from, 1)
    }

    pub fn submit_calls(
        &mut self,
        target: impl Into<Target<FunctionId>>,
        request: &SubmitRequest<Stored>,
        now: UnixMillis,
    ) -> Result<Submitted> {
        let tx = self.connection.write()?;
        let mut function = find_callable(&tx, self.scope, target)?;
        ensure_active(&function)?;
        let from = self.scope.project().unwrap_or(function.project);
        let sender = Sender::Caller {
            caller: self.actor.clone(),
            from,
            batch: request.batch,
        };
        let mut new = Vec::new();
        for call in &request.calls {
            match records::get::<Call>(&tx, CALL_BY_ID, params![call.id, Scope::All.glob()])? {
                None => new.push(call),
                Some(old) if old.function == function.id => {}
                Some(_) => {
                    return Err(StoreError::conflict(
                        "a call with this ID belongs to another function",
                    ));
                }
            }
        }

        if !new.is_empty() {
            let terms = callable(&tx, self.home, &function, from)?;
            for call in &new {
                terms.check_function_value(parts(&call.input))?;
            }
        }

        admit(&tx, function.project, from, len_u64(new.len()))?;
        meter_calls(&tx, &function, len_u64(new.len()), now)?;
        for call in &new {
            insert_call(&tx, &function, call, request.keep_ms, &sender, now)?;
        }

        // Someone asks again, so the sandboxes get another chance to start.
        if !new.is_empty() && function.failures >= MAX_START_FAILURES {
            function.clear_failures();
            update(&tx, &function, now)?;
        }

        let submitted = Submitted {
            function: function.id,
            revision: function.revision,
            window: window(&function, &revision(&tx, function.id, function.revision)?),
        };
        if !new.is_empty() {
            tx.commit()?;
        }
        Ok(submitted)
    }

    pub fn find_call(&self, id: CallId) -> Result<Call> {
        find_call(&self.connection, self.scope, id)
    }

    // Where the stream of a call goes on. Once a caller comes back for more, it has
    // a part, so the call doesn't start over after that.
    pub fn follow_call(
        &mut self,
        function: FunctionId,
        request: &StreamRequest,
        readable: &Readable,
        now: UnixMillis,
    ) -> Result<Followed> {
        let tx = self.connection.write()?;
        let found: Option<Call> =
            records::get(&tx, CALL_BY_ID, params![request.call, Scope::All.glob()])?;
        let Some(mut call) =
            found.filter(|call| call.function == function && readable.includes(call))
        else {
            return Ok(Followed::Ended(None));
        };
        if !call.stream {
            return Err(StoreError::conflict("the call was not sent as a stream"));
        }

        if !call.state.unfinished() {
            return Ok(Followed::Ended(Some(Box::new(call))));
        }

        let place = call
            .place
            .filter(|_| matches!(call.state, CallState::Running { .. }));
        if request.offset > 0 {
            if place.map(|place| place.attempt) != request.attempt {
                end(&tx, &[call], &broken("its sandbox was lost"), now)?;
                let ended = find_any(&tx, request.call)?;
                tx.commit()?;
                return Ok(Followed::Ended(Some(Box::new(ended))));
            }

            if !call.read {
                call.read = true;
                update_call(&tx, &call, timeout_ms(&tx, &call)?)?;
                tx.commit()?;
            }
        }
        Ok(place.map_or(Followed::Waiting, Followed::Running))
    }

    // The calls among `ids` that ended. One that nobody knows any more counts as
    // expired, so it has no record.
    pub fn ended_calls(
        &self,
        function: FunctionId,
        ids: &BTreeSet<CallId>,
        readable: &Readable,
    ) -> Result<Vec<(CallId, Option<Call>)>> {
        let tx = self.connection.snapshot()?;
        let mut ended = Vec::new();
        for &id in ids {
            let call = records::get::<Call>(&tx, CALL_BY_ID, params![id, Scope::All.glob()])?
                .filter(|call| call.function == function && readable.includes(call));
            if !call.as_ref().is_some_and(|call| call.state.unfinished()) {
                ended.push((id, call));
            }
        }
        Ok(ended)
    }

    // Drops the results that their caller has.
    pub fn forget_calls(
        &mut self,
        function: FunctionId,
        ids: &BTreeSet<CallId>,
        readable: &Readable,
    ) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for &id in ids {
            let call: Option<Call> = records::get(&tx, CALL_BY_ID, params![id, Scope::All.glob()])?;
            if call.is_some_and(|call| {
                call.function == function && readable.includes(&call) && !call.state.unfinished()
            }) {
                steps::forget(&tx, id)?;
                records::execute(&tx, DELETE_CALL, [id])?;
            }
        }
        tx.commit()
    }

    pub fn cancel_calls(
        &mut self,
        function: FunctionId,
        ids: &BTreeSet<CallId>,
        readable: &Readable,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut calls = Vec::new();
        for &id in ids {
            calls.extend(
                records::get::<Call>(&tx, CALL_BY_ID, params![id, Scope::All.glob()])?
                    .filter(|call| call.function == function && readable.includes(call)),
            );
        }

        end(&tx, &calls, &Outcome::Cancelled, now)?;
        tx.commit()
    }

    // Whether a sandbox makes room between two calls, since one that takes call
    // after call would keep its place forever.
    fn makes_room(&self, instance: &Instance, runner: &Runner, now: UnixMillis) -> Result<bool> {
        if runner.state != RunnerState::Starting {
            let stopping = runners::list(&self.connection, runner.function)?
                .iter()
                .filter(|runner| !runner.live())
                .count();
            if self.gives_way(instance, stopping, now)? {
                return Ok(true);
            }
        }
        runners::replaced(&self.connection, runner, now)
    }

    // The next call for the sandbox that asks. `holding` names the calls that it
    // has, so one that it never got, because the answer was lost, is sent again.
    pub fn next_call(
        &mut self,
        instance: &Instance,
        holding: &BTreeSet<CallId>,
        output_from: u64,
        now: UnixMillis,
    ) -> Result<Next<Stored>> {
        // Most sandboxes that ask have nothing to do, which takes no write.
        let leaving = {
            let tx = self.connection.snapshot()?;
            let runner = runners::find_owning(&tx, instance.id)?;
            if !runner.live() {
                return Ok(Next::Stop);
            }

            let leaving = self.makes_room(instance, &runner, now)?;
            if !leaving
                && runner.state != RunnerState::Starting
                && undelivered(&tx, instance.attempt, holding)?.is_none()
                && next_queued(&tx, &runner, now)?.is_none()
            {
                return Ok(Next::Wait);
            }
            leaving
        };

        let tx = self.connection.write()?;
        let mut runner = runners::find_owning(&tx, instance.id)?;
        if !runner.live() {
            return Ok(Next::Stop);
        }

        let spec = revision(&tx, runner.function, runner.revision)?.spec;
        if let Some(call) = undelivered(&tx, instance.attempt, holding)? {
            return Ok(Next::Call(work(&call, spec.timeout_ms)?));
        }

        let held = on_runner(&tx, instance.attempt)?.len();
        if runner.state == RunnerState::Starting {
            set_ready(&tx, &mut runner, now)?;
        } else if leaving {
            if held > 0 {
                return Ok(Next::Wait);
            }

            retire(&tx, &runner)?;
            tx.commit()?;
            return Ok(Next::Stop);
        }

        let call = if held < usize::from(spec.calls_per_sandbox) {
            next_queued(&tx, &runner, now)?
        } else {
            None
        };
        let next = match call {
            None => Next::Wait,
            Some(mut call) => {
                call.state = CallState::Running { started_at: now };
                call.waiting = None;
                call.place = Some(Place {
                    instance: instance.id,
                    attempt: instance.attempt,
                    output_from,
                    output_to: None,
                });
                update_call(&tx, &call, spec.timeout_ms)?;
                runner.state = RunnerState::Busy;
                runner.idle_since = None;
                runners::update(&tx, &runner)?;
                Next::Call(work(&call, spec.timeout_ms)?)
            }
        };
        tx.commit()?;
        Ok(next)
    }

    // Records what a runner says about its call. The first report counts; one
    // that comes after the call went elsewhere is refused.
    pub fn report_call(
        &mut self,
        instance: &Instance,
        report: &Report<Stored>,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut call = find_call(&tx, Scope::All, report.call)?;
        if call.place.map(|place| place.attempt) != Some(instance.attempt) {
            return Err(StoreError::conflict(
                "the call went to another sandbox, whose result counts",
            ));
        }

        let CallState::Running { started_at } = call.state else {
            return Ok(());
        };
        let current = revision(&tx, call.function, call.revision)?;
        if let Some(place) = &mut call.place {
            place.output_to = Some(report.output_to);
        }

        let payload = report.payload.clone();
        terms_for(&tx, call.project, None)?.check_function_value(parts(&payload))?;
        match report.verdict {
            Verdict::Returned => {
                let mut function = find(&tx, call.function)?;
                let pace = Pace::smooth(
                    function.pace.call_ms,
                    millis(now.duration_since(started_at)),
                );
                if pace != function.pace.call_ms {
                    function.pace.call_ms = pace;
                    update(&tx, &function, now)?;
                }

                finish(&tx, call, Outcome::Returned { value: payload }, now)?;
            }
            Verdict::TimedOut => interrupt(&tx, call, &Interruption::TimedOut, now)?,
            Verdict::Suspended => {
                let due = steps::wakes_at(&tx, &call, now)?;
                call.state = CallState::Queued {
                    not_before: Some(due),
                };
                update_call(&tx, &call, 0)?;
            }
            Verdict::HandedBack => {
                let cause = Interruption::Lost("its sandbox was stopped".to_owned());
                interrupt(&tx, call, &cause, now)?;
            }
            Verdict::Raised if call.errors < current.spec.retries && !call.read => {
                call.errors += 1;
                requeue(&tx, call, now)?;
            }
            Verdict::Raised | Verdict::Fatal => {
                call.errors = call.errors.saturating_add(1);
                finish(&tx, call, Outcome::Raised { error: payload }, now)?;
            }
        }

        if let Some(runner) = runners::owning_runner(&tx, instance.id)? {
            release(&tx, runner, &current, instance.attempt, now)?;
        }
        tx.commit()
    }

    // A call that the sandbox runs.
    pub fn find_held_call(&self, attempt: AttemptId, id: CallId) -> Result<Call> {
        on_runner(&self.connection, attempt)?
            .into_iter()
            .find(|call| call.id == id)
            .ok_or_else(|| StoreError::denied("the sandbox doesn't run that call"))
    }

    // Whether a sandbox that takes no more calls still has some.
    pub fn runner_holds_calls(&self, attempt: AttemptId) -> Result<bool> {
        Ok(!on_runner(&self.connection, attempt)?.is_empty())
    }

    // Ends what a sandbox that is gone was running, and retires it.
    pub fn interrupt_runner(
        &mut self,
        request: RequestId,
        attempt: AttemptId,
        cause: &Interruption,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let runner = runners::find(&tx, request)?;
        for call in on_runner(&tx, attempt)? {
            interrupt(&tx, call, cause, now)?;
        }

        if runner.live() {
            retire(&tx, &runner)?;
        }
        tx.commit()
    }

    // A call that runs too long takes its sandbox with it, since nothing else
    // ends it there. Others in the same sandbox start again elsewhere.
    pub fn time_out_calls(&mut self, function: FunctionId, now: UnixMillis) -> Result<()> {
        if records::get::<Call>(
            &self.connection,
            LIST_TIMED_OUT_CALLS,
            params![function, now],
        )?
        .is_none()
        {
            return Ok(());
        }

        let tx = self.connection.write()?;
        let late: Vec<Call> = records::list(&tx, LIST_TIMED_OUT_CALLS, params![function, now])?;
        let places: Vec<Place> = late.iter().filter_map(|call| call.place).collect();
        for call in late {
            interrupt(&tx, call, &Interruption::TimedOut, now)?;
        }

        let neighbor = Interruption::Lost("another call in its sandbox took too long".to_owned());
        for place in places {
            for call in on_runner(&tx, place.attempt)? {
                interrupt(&tx, call, &neighbor, now)?;
            }

            if let Some(runner) = runners::owning_runner(&tx, place.instance)?
                && runner.live()
            {
                retire(&tx, &runner)?;
            }
        }
        tx.commit()
    }

    // Fails the calls that wait for a sandbox.
    pub fn fail_queued_calls(
        &mut self,
        function: FunctionId,
        reason: &str,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        for call in records::list::<Call>(&tx, LIST_UNFINISHED_CALLS, [function])? {
            if matches!(call.state, CallState::Queued { .. }) {
                let outcome = Outcome::Failed {
                    reason: reason.to_owned(),
                };
                finish(&tx, call, outcome, now)?;
            }
        }
        tx.commit()
    }

    // Puts back a call whose input isn't on this controller yet.
    pub fn return_call(&mut self, id: CallId, reason: &str, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let call = find_call(&tx, Scope::All, id)?;
        let place = call.place;
        if matches!(call.state, CallState::Running { .. }) {
            interrupt(&tx, call, &Interruption::Lost(reason.to_owned()), now)?;
            if let Some(place) = place
                && let Some(mut runner) = runners::owning_runner(&tx, place.instance)?
                && runner.live()
                && on_runner(&tx, place.attempt)?.is_empty()
            {
                // It has seen nothing of the call, so even a sandbox for one call
                // can take another.
                runner.state = RunnerState::Idle;
                runner.idle_since = Some(now);
                runners::update(&tx, &runner)?;
            }
        }
        tx.commit()
    }

    // Drops the results that were kept for long enough.
    pub fn expire_calls(&mut self, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut changed = records::execute(&tx, DELETE_EXPIRED_CALLS, [now])?;
        let expired: Vec<Call> =
            records::list(&tx, LIST_EXPIRED_CALLS, params![now, MAX_EXPIRED_CALLS])?;
        for mut call in expired {
            steps::forget(&tx, call.id)?;
            call.state = CallState::Expired { expired_at: now };
            update_call(&tx, &call, 0)?;
            changed += 1;
        }

        if changed > 0 {
            tx.commit()?;
        }
        Ok(())
    }

    // The files that hold an input or a result.
    pub fn call_files(&self) -> Result<BTreeSet<ContentDigest>> {
        let tx = self.connection.snapshot()?;
        let mut files = records::values::<String>(&tx, LIST_FILES, [])?;
        files.extend(records::values::<String>(&tx, steps::LIST_FILES, [])?);
        files
            .iter()
            .flat_map(|files| files.split(' '))
            .map(|digest| {
                digest.parse().map_err(|error| {
                    StoreError::corrupt("a call names a file that is no digest").with_source(error)
                })
            })
            .collect()
    }
}

fn work(call: &Call, timeout_ms: u64) -> Result<Work<Stored>> {
    Ok(Work {
        call: call.id,
        attempt: 1 + call.errors + call.losses,
        input: call
            .input
            .clone()
            .ok_or_else(|| StoreError::corrupt("a running call has no input"))?,
        timeout_ms,
        stream: call.stream,
    })
}

fn interrupt(
    connection: &Connection,
    mut call: Call,
    cause: &Interruption,
    now: UnixMillis,
) -> Result<()> {
    let spec = revision(connection, call.function, call.revision)?.spec;
    let outcome = match cause {
        Interruption::Lost(reason) => {
            call.losses += 1;
            (call.losses > MAX_LOSSES).then(|| Outcome::Failed {
                reason: format!(
                    "lost its sandbox {} times; the last time, {reason}",
                    call.losses
                ),
            })
        }
        Interruption::Crashed(reason) => {
            call.errors = call.errors.saturating_add(1);
            (call.errors > spec.retries).then(|| Outcome::Failed {
                reason: reason.clone(),
            })
        }
        Interruption::TimedOut => {
            call.errors = call.errors.saturating_add(1);
            (call.errors > spec.retries).then_some(Outcome::TimedOut {
                timeout_ms: spec.timeout_ms,
            })
        }
    };
    match outcome {
        Some(outcome) => finish(connection, call, outcome, now),
        None if call.read => {
            let reason = match cause {
                Interruption::Lost(reason) | Interruption::Crashed(reason) => reason.clone(),
                Interruption::TimedOut => "it took too long".to_owned(),
            };
            finish(connection, call, broken(&reason), now)
        }
        None => requeue(connection, call, now),
    }
}

fn broken(reason: &str) -> Outcome {
    Outcome::Failed {
        reason: format!("its stream broke off after a part was read: {reason}"),
    }
}
