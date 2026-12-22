use std::collections::BTreeSet;

use capsid_core::{Category, ErrorReport as _, units::SECOND_MS};
use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    FunctionId, Instance, InstanceId, Name, RequestId,
    function::{
        Function, MAX_STARTING, PARAMETERS_VARIABLE, Parameters, Revision, Runner, RunnerState,
        Spec, State,
    },
    placement::Class,
    run::{self, RunSource},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore,
    functions::{
        calls::{self, Group, Queue},
        revision,
    },
    instances::{get_created, get_intent},
    placement,
    projects::policy,
    runs::OwnedLaunch,
};

// Instance names hold 63 characters; a random part follows the function's name.
const NAME_STEM: usize = 46;

const RANDOM_PART: usize = 16;

// How long a function whose project may not run it waits to look again.
const REFUSED_MS: u64 = 30 * SECOND_MS;

const LIST_RUNNERS: &str = "SELECT record FROM function_runners WHERE function = ?1 ORDER BY rowid";

const RUNNER_BY_REQUEST: &str = "SELECT record FROM function_runners WHERE request = ?1";

const OWNING_RUNNER: &str = "
    SELECT r.record FROM function_runners r
    JOIN instances i ON i.creation_request = r.request
    WHERE i.id = ?1";

const STOP_REQUESTED: &str = "
    SELECT EXISTS(SELECT 1 FROM operations
        WHERE instance = ?1 AND json_extract(record, '$.action') IN ('stop', 'remove'))";

const INSERT_RUNNER: &str = "
    INSERT INTO function_runners (request, function, revision, state, record, parameters)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

const UPDATE_RUNNER: &str =
    "UPDATE function_runners SET state = ?2, record = ?3 WHERE request = ?1";

const DELETE_RUNNER: &str = "DELETE FROM function_runners WHERE request = ?1";

pub(crate) fn list(connection: &Connection, function: FunctionId) -> Result<Vec<Runner>> {
    records::list(connection, LIST_RUNNERS, [function])
}

pub(crate) fn find(connection: &Connection, request: RequestId) -> Result<Runner> {
    records::find(
        connection,
        RUNNER_BY_REQUEST,
        [request],
        Resource::Run,
        request,
    )
}

pub(crate) fn update(connection: &Connection, runner: &Runner) -> Result<()> {
    records::update(
        connection,
        UPDATE_RUNNER,
        params![
            runner.run_request,
            runner.state.as_str(),
            records::encode(runner)?
        ],
        Resource::Run,
        runner.run_request,
    )
}

pub(crate) fn retire(connection: &Connection, runner: &Runner) -> Result<()> {
    update(
        connection,
        &Runner {
            state: RunnerState::Retiring,
            ..runner.clone()
        },
    )
}

pub(crate) fn owning_runner(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Option<Runner>> {
    records::get(connection, OWNING_RUNNER, [instance])
}

pub(crate) fn find_owning(connection: &Connection, instance: InstanceId) -> Result<Runner> {
    owning_runner(connection, instance)?
        .ok_or_else(|| StoreError::denied("only the sandboxes of a function may ask for its calls"))
}

// The runner that an instance is, if it waits for a call and so gives way to
// other work.
pub(crate) fn idle(connection: &Connection, instance: InstanceId) -> Result<Option<Runner>> {
    Ok(owning_runner(connection, instance)?.filter(|runner| runner.state == RunnerState::Idle))
}

// The name of the function that a run starts a sandbox for, and how much it
// matters. As many sandboxes are urgent as the calls need that someone waits for.
pub(crate) fn starting(
    connection: &Connection,
    request: RequestId,
    now: UnixMillis,
) -> Result<Option<(String, Class)>> {
    let Some(runner) = records::get::<Runner>(connection, RUNNER_BY_REQUEST, [request])? else {
        return Ok(None);
    };
    let awaited = calls::awaited(connection, runner.function, &group(&runner), now)?;
    let per_sandbox = revision(connection, runner.function, runner.revision)?
        .spec
        .target_calls();
    let ahead = list(connection, runner.function)?
        .iter()
        .filter(|other| group(other) == group(&runner) && other.state == RunnerState::Starting)
        .position(|other| other.run_request == request)
        .unwrap_or_default();
    let class = if ahead * usize::from(per_sandbox) < awaited {
        Class::Urgent
    } else {
        Class::Batch
    };
    let function = super::find(connection, runner.function)?;
    Ok(Some((function.name.to_string(), class)))
}

// Whether an idle sandbox is one of those that its function keeps for later
// calls. The others only stay for a while.
pub(crate) fn warm(connection: &Connection, runner: &Runner) -> Result<bool> {
    let function = super::find(connection, runner.function)?;
    if function.state != State::Active || group(runner).revision != function.revision {
        return Ok(false);
    }

    Ok(list(connection, runner.function)?
        .iter()
        .filter(|other| {
            other.revision == runner.revision
                && other.parameters.is_empty()
                && other.state == RunnerState::Idle
        })
        .take(usize::from(function.warm))
        .any(|other| other.run_request == runner.run_request))
}

pub(crate) fn instance(connection: &Connection, runner: &Runner) -> Result<Option<Instance>> {
    get_created(connection, runner.run_request)
}

// Why the runner's sandbox has not started.
pub(crate) fn obstacle(connection: &Connection, runner: &Runner) -> Result<Option<String>> {
    Ok(
        match get_intent(connection, runner.run_request)?.map(|intent| intent.state) {
            Some(run::State::Pending {
                blocked: Some(blocked),
                ..
            }) => Some(blocked.reason),
            Some(run::State::Failed { reason }) => Some(reason),
            _ => None,
        },
    )
}

// What the run that starts a runner must ask for.
pub(crate) fn launch_source(
    connection: &Connection,
    request: RequestId,
) -> Result<Option<OwnedLaunch>> {
    let Some(runner) = records::get::<Runner>(connection, RUNNER_BY_REQUEST, [request])? else {
        return Ok(None);
    };
    let function = super::find(connection, runner.function)?;
    let Revision {
        spec,
        manifest,
        mut sandbox,
        ..
    } = revision(connection, runner.function, runner.revision)?;
    let mut run = spec.run();
    run.name = instance_name(&function.name, request)?;
    sandbox.name = run.name.clone();
    if !runner.parameters.is_empty() {
        let parameters = records::encode(&runner.parameters)?;
        for environment in [&mut run.launch.environment, &mut sandbox.environment] {
            environment.insert(PARAMETERS_VARIABLE.to_owned(), parameters.clone());
        }
    }

    Ok(Some(OwnedLaunch {
        project: function.project,
        run,
        source: RunSource::Resolved {
            manifest,
            spec: Box::new(sandbox),
        },
    }))
}

fn instance_name(function: &Name, request: RequestId) -> Result<Name> {
    let random: String = request
        .to_string()
        .chars()
        .filter(char::is_ascii_hexdigit)
        .take(RANDOM_PART)
        .collect();
    let stem: String = function.as_str().chars().take(NAME_STEM).collect();
    Ok(Name::create(format!(
        "{}-{random}",
        stem.trim_end_matches(['-', '_', '.'])
    ))?)
}

fn group(runner: &Runner) -> Group {
    Group {
        revision: runner.revision,
        parameters: runner.parameters.clone(),
    }
}

// When a sandbox is old enough to be replaced.
fn expires_at(runner: &Runner, spec: &Spec) -> Option<UnixMillis> {
    Some(
        runner
            .ready_at?
            .after(spec.max_age_ms.filter(|_| spec.reuse)?),
    )
}

fn aged(runner: &Runner, spec: &Spec, now: UnixMillis) -> bool {
    expires_at(runner, spec).is_some_and(|at| at.reached_by(now))
}

// Whether an old sandbox can go now. It stays while others of its group get
// ready. Without room for both, the old ones go one after another.
pub(crate) fn replaced(connection: &Connection, runner: &Runner, now: UnixMillis) -> Result<bool> {
    let spec = revision(connection, runner.function, runner.revision)?.spec;
    let Some(expired) = expires_at(runner, &spec).filter(|at| at.reached_by(now)) else {
        return Ok(false);
    };
    let function = super::find(connection, runner.function)?;
    let all = list(connection, runner.function)?;
    let live = all.iter().filter(|other| other.live()).count();
    let mut full = live >= usize::from(function.max_sandboxes);
    let mut renewed = false;
    let mut first = true;
    for other in all.iter().filter(|other| group(other) == group(runner)) {
        match other.state {
            RunnerState::Starting if obstacle(connection, other)?.is_none() => return Ok(false),
            RunnerState::Starting => full = true,
            RunnerState::Idle | RunnerState::Busy => {
                renewed |= other
                    .ready_at
                    .is_some_and(|ready| expired.reached_by(ready));
                first &=
                    (runner.ready_at, runner.run_request) <= (other.ready_at, other.run_request);
            }
            RunnerState::Retiring => first = false,
            RunnerState::Removed => {}
        }
    }
    Ok(renewed || full && first)
}

// The sandboxes that one group of calls has and needs.
struct Supply {
    starting: Vec<Runner>,

    idle: Vec<Runner>,

    // How many more should wait for calls.
    missing: usize,

    excess: usize,
}

impl Supply {
    fn of(
        connection: &Connection,
        function: &Function,
        current: &Revision,
        group: &Group,
        runners: &[Runner],
        queue: Queue,
        now: UnixMillis,
    ) -> Result<Self> {
        let of = |state| {
            runners
                .iter()
                .filter(move |runner| self::group(runner) == *group && runner.state == state)
                .cloned()
                .collect::<Vec<_>>()
        };
        let (starting, idle) = (of(RunnerState::Starting), of(RunnerState::Idle));
        let busy = of(RunnerState::Busy);
        let target = usize::from(current.spec.target_calls());
        // Calls that go to sandboxes which have others already.
        let shared = if current.spec.reuse {
            (busy.len() * target).saturating_sub(calls::running(connection, function.id, group)?)
        } else {
            0
        };
        // A new sandbox would come too late for the calls that the present ones
        // finish until then. If the first has waited for that long, they take
        // longer than those before.
        let late = queue
            .since
            .is_some_and(|since| since.after(function.pace.setup_ms).reached_by(now));
        let meanwhile = if current.spec.reuse && !late {
            function
                .pace
                .finished_meanwhile((busy.len() + idle.len()) * target)
        } else {
            0
        };
        let warm = if current.number == function.revision
            && function.state == State::Active
            && group.parameters.is_empty()
        {
            usize::from(function.warm)
        } else {
            0
        };
        // Those that take the place of old ones.
        let old = |runners: &[Runner]| {
            runners
                .iter()
                .filter(|runner| aged(runner, &current.spec, now))
                .count()
        };
        // At least one sandbox has to be there for the first call.
        let needed = queue.calls.saturating_sub(shared);
        let beyond = if busy.is_empty() && idle.is_empty() {
            needed
        } else {
            needed
                .saturating_sub(meanwhile)
                .max(needed.min(idle.len() * target))
        };
        let wanted = beyond.div_ceil(target) + warm + old(&busy);
        let waiting = starting.len() + idle.len() - old(&idle);
        Ok(Self {
            missing: wanted.saturating_sub(waiting),
            excess: (starting.len() + idle.len()).saturating_sub(wanted),
            starting,
            idle,
        })
    }
}

// What one pass over a function's sandboxes did.
#[derive(Default)]
struct Pass {
    retired: usize,

    added: Vec<Runner>,

    refusal: Option<String>,
}

// Retires the sandboxes that are too many, and the old ones that were replaced.
// Those without a sandbox go at once, and the others after a while.
fn give_up(
    connection: &Connection,
    supply: &Supply,
    spec: &Spec,
    at_once: bool,
    now: UnixMillis,
) -> Result<usize> {
    let mut excess = supply.excess;
    let mut retired = 0;
    for runner in supply.starting.iter().rev() {
        if excess > 0 && instance(connection, runner)?.is_none() {
            retire(connection, runner)?;
            excess -= 1;
            retired += 1;
        }
    }

    for runner in &supply.idle {
        let leaving = match instance(connection, runner)? {
            Some(instance) => placement::leaving(connection, instance.worker)?,
            None => false,
        };
        let rested = runner
            .idle_since
            .is_some_and(|since| since.after(spec.idle_ms).reached_by(now));
        if leaving || replaced(connection, runner, now)? || excess > 0 && (at_once || rested) {
            retire(connection, runner)?;
            excess = excess.saturating_sub(1);
            retired += 1;
        }
    }
    Ok(retired)
}

fn add(connection: &Connection, function: FunctionId, group: &Group) -> Result<Runner> {
    let runner = Runner {
        function,
        revision: group.revision,
        run_request: RequestId::internal(),
        stop_request: RequestId::internal(),
        remove_request: RequestId::internal(),
        state: RunnerState::Starting,
        parameters: group.parameters.clone(),
        placed_at: None,
        ready_at: None,
        idle_since: None,
        start_deadline_at: None,
    };
    records::execute(
        connection,
        INSERT_RUNNER,
        params![
            runner.run_request,
            function,
            runner.revision,
            runner.state.as_str(),
            records::encode(&runner)?,
            records::encode(&runner.parameters)?
        ],
    )?;
    Ok(runner)
}

impl ControllerStore {
    pub fn list_function_runners(&self, function: FunctionId) -> Result<Vec<Runner>> {
        list(&self.connection, function)
    }

    // Adds the sandboxes that a function lacks for its queue and its warm ones,
    // and retires those that it doesn't need.
    pub fn size_function(&mut self, id: FunctionId, now: UnixMillis) -> Result<Vec<Runner>> {
        let tx = self.connection.write()?;
        let function = super::find(&tx, id)?;
        if function.state != State::Active {
            return Ok(Vec::new());
        }

        let runners = list(&tx, id)?;
        // Calls of an old revision were sent first.
        let mut queued = calls::queued(&tx, id, now)?;
        let newest = Group {
            revision: function.revision,
            parameters: Parameters::default(),
        };
        for group in runners.iter().map(group).chain([newest]) {
            if !queued.iter().any(|(other, _)| *other == group) {
                queued.push((group, Queue::default()));
            }
        }

        queued.sort_by_key(|(group, _)| group.revision);
        let mut live = runners.iter().filter(|runner| runner.live()).count();
        let mut starting = runners
            .iter()
            .filter(|runner| runner.state == RunnerState::Starting)
            .count();
        let paused =
            function.blocked.is_some() && function.retry_at.is_none_or(|at| !at.reached_by(now));
        // The sets of parameters that have sandboxes. Another one waits until a
        // set that no call needs has given up its own.
        let mut sets: BTreeSet<Parameters> = runners
            .iter()
            .filter(|runner| runner.live())
            .map(|runner| runner.parameters.clone())
            .collect();
        let most = usize::from(
            revision(&tx, id, function.revision)?
                .spec
                .max_parameter_sets,
        );
        let crowded = sets.len() >= most
            && queued
                .iter()
                .any(|(group, queue)| queue.calls > 0 && !sets.contains(&group.parameters));
        let mut pass = Pass::default();
        for (group, queue) in queued {
            let current = revision(&tx, id, group.revision)?;
            let supply = Supply::of(&tx, &function, &current, &group, &runners, queue, now)?;
            let at_once = group.revision != function.revision || crowded;
            pass.retired += give_up(&tx, &supply, &current.spec, at_once, now)?;
            let admitted = sets.contains(&group.parameters) || sets.len() < most;
            if paused || supply.missing == 0 || !admitted {
                continue;
            }

            // The project's rules may have changed since the deploy. The calls
            // wait until they allow the sandbox again.
            match policy::check(&tx, None, function.project, &current.sandbox) {
                Err(error) if error.category() == Category::PermissionDenied => {
                    pass.refusal = Some(error.report().to_string());
                    continue;
                }
                checked => checked?,
            }

            for _ in 0..supply.missing {
                if live - pass.retired.min(live) >= usize::from(function.max_sandboxes)
                    || starting >= MAX_STARTING
                {
                    break;
                }

                pass.added.push(add(&tx, id, &group)?);
                sets.insert(group.parameters.clone());
                live += 1;
                starting += 1;
            }
        }

        let changed = pass.retired > 0 || !pass.added.is_empty() || pass.refusal.is_some();
        if let Some(reason) = pass.refusal {
            super::update(
                &tx,
                &Function {
                    blocked: Some(reason),
                    retry_at: Some(now.after(REFUSED_MS)),
                    ..function
                },
                now,
            )?;
        }

        if changed {
            tx.commit()?;
        }
        Ok(pass.added)
    }

    pub fn begin_runner(&mut self, request: RequestId, now: UnixMillis) -> Result<()> {
        let OwnedLaunch { run, source, .. } = launch_source(&self.connection, request)?
            .ok_or_else(|| StoreError::missing(Resource::Run, request.to_string()))?;
        self.begin_run(request, run, source, now)?;
        Ok(())
    }

    // Notes when a sandbox got its worker and, once its program runs, until when it
    // must ask for a call.
    pub fn await_runner(
        &mut self,
        request: RequestId,
        running: bool,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut runner = find(&tx, request)?;
        if runner.state != RunnerState::Starting
            || runner.placed_at.is_some() && (!running || runner.start_deadline_at.is_some())
        {
            return Ok(());
        }

        runner.placed_at.get_or_insert(now);
        if running {
            let spec = revision(&tx, runner.function, runner.revision)?.spec;
            runner.start_deadline_at = Some(now.after(spec.setup_timeout_ms));
        }

        update(&tx, &runner)?;
        tx.commit()
    }

    pub fn find_owning_runner(&self, instance: InstanceId) -> Result<Runner> {
        find_owning(&self.connection, instance)
    }

    pub fn retire_runner(&mut self, request: RequestId) -> Result<()> {
        let tx = self.connection.write()?;
        let runner = find(&tx, request)?;
        if !runner.live() {
            return Ok(());
        }

        retire(&tx, &runner)?;
        tx.commit()
    }

    // Records that a sandbox never asked for a call, and counts it when the
    // sandbox itself is to blame.
    pub fn fail_runner(
        &mut self,
        request: RequestId,
        reason: &str,
        retry_at: impl FnOnce(u32) -> UnixMillis,
        now: UnixMillis,
    ) -> Result<Function> {
        let tx = self.connection.write()?;
        let runner = find(&tx, request)?;
        let mut function = super::find(&tx, runner.function)?;
        function.failures = function.failures.saturating_add(1);
        function.retry_at = Some(retry_at(function.failures));
        function.blocked = Some(reason.to_owned());
        super::update(&tx, &function, now)?;
        retire(&tx, &runner)?;
        tx.commit()?;
        Ok(function)
    }

    pub fn forget_runner(&mut self, request: RequestId) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(&tx, DELETE_RUNNER, [request])?;
        tx.commit()
    }

    pub fn get_runner_instance(&self, runner: &Runner) -> Result<Option<Instance>> {
        instance(&self.connection, runner)
    }

    // Whether someone stopped the instance, such as an operator, a drain, or
    // more urgent work.
    pub fn stop_requested(&self, instance: InstanceId) -> Result<bool> {
        records::exists(&self.connection, STOP_REQUESTED, [instance])
    }
}
