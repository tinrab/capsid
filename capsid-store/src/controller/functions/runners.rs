use capsid_core::{Category, units::SECOND_MS};
use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    FunctionId, Instance, InstanceId, Name, RequestId,
    function::{
        Function, IDLE_MS, MAX_STARTING, Revision, Runner, RunnerState, START_TIMEOUT_MS, State,
    },
    placement::Class,
    run::{self, RunSource},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore,
    functions::{calls, find, revision},
    instances::{INSTANCE_BY_CREATION, get_intent},
    placement,
    projects::policy,
    runs::OwnedLaunch,
};

// Instance names hold 63 characters; a random part follows the function's name.
const NAME_STEM: usize = 46;

const RANDOM_PART: usize = 16;

// How long a function whose project may not run it waits to look again.
const REFUSED_MS: u64 = 30 * SECOND_MS;

const LIST: &str = "SELECT record FROM function_runners WHERE function = ?1 ORDER BY rowid";

const RUNNER: &str = "SELECT record FROM function_runners WHERE request = ?1";

const OWNING: &str = "
    SELECT r.record FROM function_runners r
    JOIN instances i ON i.creation_request = r.request
    WHERE i.id = ?1";

const STOP_REQUESTED: &str = "
    SELECT EXISTS(SELECT 1 FROM operations
        WHERE instance = ?1 AND json_extract(record, '$.action') IN ('stop', 'remove'))";

const INSERT: &str = "
    INSERT INTO function_runners (request, function, revision, state, record)
    VALUES (?1, ?2, ?3, ?4, ?5)";

const UPDATE: &str = "UPDATE function_runners SET state = ?2, record = ?3 WHERE request = ?1";

const DELETE: &str = "DELETE FROM function_runners WHERE request = ?1";

pub(crate) fn list(connection: &Connection, function: FunctionId) -> Result<Vec<Runner>> {
    records::list(connection, LIST, [function])
}

pub(crate) fn update(connection: &Connection, runner: &Runner) -> Result<()> {
    records::update(
        connection,
        UPDATE,
        params![
            runner.run_request,
            runner.state.as_str(),
            records::encode(runner)?
        ],
        Resource::Function,
        runner.function,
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
    records::get(connection, OWNING, [instance])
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
    let Some(runner) = records::get::<Runner>(connection, RUNNER, [request])? else {
        return Ok(None);
    };
    let awaited = calls::awaited(connection, runner.function, runner.revision, now)?;
    let per_sandbox = revision(connection, runner.function, runner.revision)?
        .spec
        .calls_per_sandbox;
    let ahead = list(connection, runner.function)?
        .iter()
        .filter(|other| other.revision == runner.revision && other.state == RunnerState::Starting)
        .position(|other| other.run_request == request)
        .unwrap_or_default();
    let class = if ahead * usize::from(per_sandbox) < awaited {
        Class::Urgent
    } else {
        Class::Batch
    };
    let function = find(connection, runner.function)?;
    Ok(Some((function.name.to_string(), class)))
}

// Whether an idle sandbox is one of those that its function keeps for later
// calls. The others only stay for a while.
pub(crate) fn warm(connection: &Connection, runner: &Runner) -> Result<bool> {
    let function = find(connection, runner.function)?;
    if function.state != State::Active || function.revision != runner.revision {
        return Ok(false);
    }

    let kept = revision(connection, runner.function, runner.revision)?
        .spec
        .warm;
    Ok(list(connection, runner.function)?
        .iter()
        .filter(|other| other.revision == runner.revision && other.state == RunnerState::Idle)
        .take(usize::from(kept))
        .any(|other| other.run_request == runner.run_request))
}

pub(crate) fn instance(connection: &Connection, runner: &Runner) -> Result<Option<Instance>> {
    records::get(connection, INSTANCE_BY_CREATION, [runner.run_request])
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
    let Some(runner) = records::get::<Runner>(connection, RUNNER, [request])? else {
        return Ok(None);
    };
    let function = find(connection, runner.function)?;
    let Revision {
        spec,
        manifest,
        mut sandbox,
        ..
    } = revision(connection, runner.function, runner.revision)?;
    let mut run = spec.run();
    run.name = instance_name(&function.name, request)?;
    sandbox.name = run.name.clone();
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

// The sandboxes that one revision has and needs.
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
        runners: &[Runner],
        queued: usize,
    ) -> Result<Self> {
        let of = |state| {
            runners
                .iter()
                .filter(move |runner| runner.revision == current.number && runner.state == state)
                .cloned()
                .collect::<Vec<_>>()
        };
        let (starting, idle) = (of(RunnerState::Starting), of(RunnerState::Idle));
        let per_sandbox = usize::from(current.spec.calls_per_sandbox);
        // Calls that go to sandboxes which have others already.
        let shared = if current.spec.reuse {
            (of(RunnerState::Busy).len() * per_sandbox).saturating_sub(calls::running(
                connection,
                function.id,
                current.number,
            )?)
        } else {
            0
        };
        let warm = if current.number == function.revision && function.state == State::Active {
            usize::from(current.spec.warm)
        } else {
            0
        };
        let wanted = queued.saturating_sub(shared).div_ceil(per_sandbox) + warm;
        let waiting = starting.len() + idle.len();
        Ok(Self {
            missing: wanted.saturating_sub(waiting),
            excess: waiting.saturating_sub(wanted),
            starting,
            idle,
        })
    }
}

impl ControllerStore {
    pub fn function_runners(&self, function: FunctionId) -> Result<Vec<Runner>> {
        list(&self.connection, function)
    }

    // Adds the sandboxes that a function lacks for its queue and its warm ones,
    // and retires those that it doesn't need.
    pub fn size_function(&mut self, id: FunctionId, now: UnixMillis) -> Result<Vec<Runner>> {
        let tx = self.connection.write()?;
        let function = find(&tx, id)?;
        if function.state != State::Active {
            return Ok(Vec::new());
        }

        let runners = list(&tx, id)?;
        let mut queued = calls::queued(&tx, id, now)?;
        for number in runners
            .iter()
            .map(|runner| runner.revision)
            .chain([function.revision])
        {
            if !queued.iter().any(|(revision, _)| *revision == number) {
                queued.push((number, 0));
            }
        }

        // Calls of an old revision were sent first.
        queued.sort_unstable();
        let mut live = runners.iter().filter(|runner| runner.live()).count();
        let mut starting = runners
            .iter()
            .filter(|runner| runner.state == RunnerState::Starting)
            .count();
        let paused =
            function.blocked.is_some() && function.retry_at.is_none_or(|at| !at.reached_by(now));
        let mut retired = 0;
        let mut added = Vec::new();
        let mut refusal = None;
        for (number, waiting) in queued {
            let current = revision(&tx, id, number)?;
            let supply = Supply::of(&tx, &function, &current, &runners, waiting)?;
            let old = number != function.revision;
            let mut excess = supply.excess;
            // Those without a sandbox go at once, and the others after a while.
            for runner in supply.starting.iter().rev() {
                if excess > 0 && instance(&tx, runner)?.is_none() {
                    retire(&tx, runner)?;
                    excess -= 1;
                    retired += 1;
                }
            }

            for runner in &supply.idle {
                let leaving = match instance(&tx, runner)? {
                    Some(instance) => placement::leaving(&tx, instance.worker)?,
                    None => false,
                };
                let rested = runner
                    .idle_since
                    .is_some_and(|since| since.after(IDLE_MS).reached_by(now));
                if leaving || excess > 0 && (old || rested) {
                    retire(&tx, runner)?;
                    excess = excess.saturating_sub(1);
                    retired += 1;
                }
            }

            if paused || supply.missing == 0 {
                continue;
            }

            // The project's rules may have changed since the deploy. The calls
            // wait until they allow the sandbox again.
            match policy::check(&tx, None, function.project, &current.sandbox) {
                Err(error) if error.category() == Category::PermissionDenied => {
                    refusal = Some(error.to_string());
                    continue;
                }
                checked => checked?,
            }

            for _ in 0..supply.missing {
                if live - retired.min(live) >= usize::from(current.spec.max_sandboxes)
                    || starting >= MAX_STARTING
                {
                    break;
                }

                let runner = Runner {
                    function: id,
                    revision: number,
                    run_request: RequestId::internal(),
                    stop_request: RequestId::internal(),
                    remove_request: RequestId::internal(),
                    state: RunnerState::Starting,
                    ready_at: None,
                    idle_since: None,
                    start_deadline: None,
                };
                records::execute(
                    &tx,
                    INSERT,
                    params![
                        runner.run_request,
                        id,
                        number,
                        runner.state.as_str(),
                        records::encode(&runner)?
                    ],
                )?;
                live += 1;
                starting += 1;
                added.push(runner);
            }
        }

        let refused = refusal.is_some();
        if let Some(reason) = refusal {
            super::update(
                &tx,
                &Function {
                    blocked: Some(reason),
                    retry_at: Some(now.after(REFUSED_MS)),
                    ..function
                },
            )?;
        }

        if retired > 0 || !added.is_empty() || refused {
            tx.commit()?;
        }
        Ok(added)
    }

    pub fn begin_runner(&mut self, runner: &Runner) -> Result<()> {
        let OwnedLaunch { run, source, .. } = launch_source(&self.connection, runner.run_request)?
            .ok_or_else(|| StoreError::missing(Resource::Run, runner.run_request.to_string()))?;
        self.begin_run(runner.run_request, run, source)?;
        Ok(())
    }

    // Starts the time within which a placed sandbox must ask for a call.
    pub fn await_runner(&mut self, runner: &Runner, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let Some(mut current) = records::get::<Runner>(&tx, RUNNER, [runner.run_request])? else {
            return Ok(());
        };
        if current.state == RunnerState::Starting && current.start_deadline.is_none() {
            current.start_deadline = Some(now.after(START_TIMEOUT_MS));
            update(&tx, &current)?;
            tx.commit()?;
        }
        Ok(())
    }

    pub fn retire_runner(&mut self, runner: &Runner) -> Result<()> {
        let tx = self.connection.write()?;
        if let Some(current) = records::get::<Runner>(&tx, RUNNER, [runner.run_request])?
            && current.live()
        {
            retire(&tx, &current)?;
            tx.commit()?;
        }
        Ok(())
    }

    // Records that a sandbox never asked for a call, and counts it when the
    // sandbox itself is to blame.
    pub fn fail_runner(
        &mut self,
        runner: &Runner,
        reason: &str,
        retry_at: impl FnOnce(u32) -> UnixMillis,
    ) -> Result<Function> {
        let tx = self.connection.write()?;
        let mut function = find(&tx, runner.function)?;
        function.failures = function.failures.saturating_add(1);
        function.retry_at = Some(retry_at(function.failures));
        function.blocked = Some(reason.to_owned());
        super::update(&tx, &function)?;
        retire(&tx, runner)?;
        tx.commit()?;
        Ok(function)
    }

    pub fn forget_runner(&mut self, runner: &Runner) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(&tx, DELETE, [runner.run_request])?;
        tx.commit()
    }

    pub fn function_of(&self, instance: InstanceId) -> Result<FunctionId> {
        owning_runner(&self.connection, instance)?
            .map(|runner| runner.function)
            .ok_or_else(|| StoreError::denied("only the sandboxes of a function get calls from it"))
    }

    pub fn runner_instance(&self, runner: &Runner) -> Result<Option<Instance>> {
        instance(&self.connection, runner)
    }

    // Whether someone stopped the instance, such as an operator, a drain, or
    // more urgent work.
    pub fn stop_requested(&self, instance: InstanceId) -> Result<bool> {
        records::exists(&self.connection, STOP_REQUESTED, [instance])
    }
}
