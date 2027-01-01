mod cache;
mod sandbox;

use std::{collections::BTreeSet, fs::File};

use capsid_controller::Context;
use capsid_core::{Category, IgnoreNotFound as _, units::KIB};
use capsid_dataset::Key;
use capsid_error::{Error, Result};
use capsid_model::{
    Instance, Name, ObservedState, OperationKind, ProjectId, RequestId,
    image::{
        build::{Build, BuildRequest, Context as BuildContext, State},
        request,
        version::Origin,
    },
    run::{self, RunResponse},
    time::UnixMillis,
};
use capsid_preparation::requests::Built;
use capsid_protocol::{ExitOutcome, read_bounded, reason};
use capsid_store::{BuildOutput, Requester, Scope};

pub use self::sandbox::Sandbox;
use self::sandbox::{ARCHIVE, FAILURE, IMAGES};
use crate::runs;

const SIGTERM: i32 = 15;

// How a shell that waited for a program ends once a signal stopped both.
const TERMINATED: i32 = 128 + SIGTERM;

const MAX_FAILURE_BYTES: u64 = 8 * KIB;

// How `buildctl` starts the last line of a failed build.
const SOLVE_ERROR: &str = "error: failed to solve: ";

// The builds that use a cache at the moment.
type Caches = BTreeSet<(ProjectId, Name)>;

// Takes on a build, whose `sandbox` admission hooks have seen.
pub fn accept(context: &mut Context<'_>, request: BuildRequest, sandbox: Sandbox) -> Result<Build> {
    if let Some(build) = context.store.replay_image_build(&request)? {
        return Ok(build);
    }

    context.store.check_bindings(&sandbox.run.launch.secrets)?;
    cache::own_dataset(context, &IMAGES.parse()?, BuildOutput::Images)?;
    let store = &mut *context.store;
    let mut build = Build {
        request,
        project: store.project(),
        created_by: store.actor().cloned(),
        created_at: context.wall,
        run: sandbox.run,
        instance: None,
        notes: sandbox.notes,
        state: State::Waiting { reason: None },
    };
    store.add_image_build(&mut build)?;
    Ok(build)
}

// Stops a build whose image isn't made yet.
pub fn cancel(context: &mut Context<'_>, id: RequestId) -> Result<Build> {
    let build = context.store.find_image_build(id)?;
    if matches!(build.state, State::Running) {
        stop(context, &build)?;
    }
    Ok(context.store.cancel_image_build(id)?)
}

fn stop(context: &mut Context<'_>, build: &Build) -> Result<()> {
    let store = &mut *context.store;
    match runs::status(store, build.run_request()) {
        Ok(RunResponse::Pending(_)) => {
            runs::cancel(store, build.run_request(), context.wall)?;
        }
        // One that ended by itself is being removed.
        Ok(RunResponse::Created(creation)) if creation.instance.completion.is_none() => {
            store.request_operation(
                creation.instance.id,
                RequestId::new(),
                OperationKind::Stop,
                context.wall,
            )?;
        }
        Ok(RunResponse::Created(_)) => {}
        Err(error) if error.is_not_found() => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

pub fn poll(context: &mut Context<'_>) -> Result<()> {
    let builds = context.store.list_active_image_builds()?;
    let mut caches = Caches::new();
    for build in &builds {
        if !matches!(build.state, State::Waiting { .. }) {
            caches.insert((build.project, build.cache_name()?));
        }
    }

    for build in builds {
        let id = build.id();
        context.store.act_for(Requester {
            scope: Scope::Project(build.project),
            home: None,
            actor: build.created_by.clone(),
        });
        let advanced = advance(context, build, &mut caches);
        context.store.act_for(Requester::controller());
        context.failures.isolate("image build", id, advanced)?;
    }
    Ok(())
}

fn advance(context: &mut Context<'_>, mut build: Build, caches: &mut Caches) -> Result<()> {
    let state = match build.state {
        State::Waiting { .. } => prepare(context, &mut build, caches),
        State::Running => follow(context, &mut build),
        State::Storing { since } => store(context, &build, since),
        State::Built { .. } | State::Failed { .. } | State::Cancelled => return Ok(()),
    };
    build.state = match state {
        Err(error) if !error.is_infrastructure() && !error.is_busy() => State::Failed {
            category: error.category(),
            reason: reason::of(&error),
            output: None,
        },
        state => state?,
    };
    context.store.update_image_build(&build)?;
    Ok(())
}

// Mounts the cache once no other build uses it. The mounts are recorded before
// the sandbox is asked for, so that a new leader asks for the same one.
fn prepare(context: &mut Context<'_>, build: &mut Build, caches: &mut Caches) -> Result<State> {
    let name = build.cache_name()?;
    if !caches.insert((build.project, name.clone())) {
        return Ok(State::Waiting {
            reason: Some(format!("another build uses the cache {name}")),
        });
    }

    Ok(match cache::attach(context, build)? {
        Some(reason) => State::Waiting {
            reason: Some(reason),
        },
        None => State::Running,
    })
}

fn follow(context: &mut Context<'_>, build: &mut Build) -> Result<State> {
    let request = build.run_request();
    let response = match runs::status(context.store, request) {
        Err(error) if error.is_not_found() => {
            match runs::start(context, request, build.run.clone()) {
                // The build was accepted before the project filled.
                Err(error) if error.category() == Category::QuotaExceeded => {
                    return Ok(State::Running);
                }
                response => response?,
            }
        }
        response => response?,
    };
    match response {
        RunResponse::Pending(intent) => match intent.state {
            run::State::Pending { .. } | run::State::Created { .. } => Ok(State::Running),
            run::State::Failed { reason } => Err(Error::internal(reason)),
            run::State::Cancelled => Ok(State::Cancelled),
        },
        RunResponse::Created(creation) => {
            let instance = creation.instance;
            build.instance = Some(instance.id);
            if late(&instance, context.wall) {
                stop(context, build)?;
            }
            outcome(&instance, context.wall)
        }
    }
}

fn late(instance: &Instance, now: UnixMillis) -> bool {
    instance.lifetime_ends_at.is_some_and(|end| end <= now)
}

// Where a build is by what became of its sandbox, which is removed once it
// ends. One on a worker that is away doesn't tell that its time was over.
fn outcome(instance: &Instance, now: UnixMillis) -> Result<State> {
    let observed = match &instance.completion {
        Some(completion) => &completion.attempt.observed,
        None => &instance.observed,
    };
    match observed {
        ObservedState::Stopped {
            outcome: Some(outcome),
        } if outcome.succeeded() => Ok(State::Storing { since: now }),
        _ if late(instance, now) => Err(Error::timed_out("the build took longer than it may")),
        ObservedState::Pending { .. }
        | ObservedState::Running { .. }
        | ObservedState::Unknown { .. } => Ok(State::Running),
        ObservedState::Stopped {
            outcome: None | Some(ExitOutcome::Code(TERMINATED) | ExitOutcome::Signal(SIGTERM)),
        }
        | ObservedState::Deleting
        | ObservedState::Removed => Err(Error::conflict(
            "the build's sandbox was stopped before the build was done",
        )),
        ObservedState::Interrupted { .. } => Err(Error::conflict(
            "the worker of the build's sandbox went down before the build was done",
        )),
        ObservedState::Stopped {
            outcome: Some(outcome),
        } => Err(Error::internal(format!("BuildKit ended with {outcome}"))),
        ObservedState::Failed {
            category, reason, ..
        } => Err(Error::failure(
            category.unwrap_or(Category::Internal),
            format!("the build's sandbox failed: {reason}"),
        )),
    }
}

// Names the image once its archive is here, unless the Dockerfile didn't build.
fn store(context: &mut Context<'_>, build: &Build, since: UnixMillis) -> Result<State> {
    let written = match build.instance {
        Some(instance) => context
            .store
            .find_build_output(&IMAGES.parse()?, instance)?,
        None => None,
    };
    let key = written.map(|version| Key {
        project: build.project,
        manifest: version.manifest,
    });
    let Some(key) = key.filter(|key| capsid_dataset::holds(context.root, key)) else {
        // A large image can take as long to get here as it took to build.
        if since.after(build.request.timeout_ms()) > context.wall {
            return Ok(State::Storing { since });
        }
        return Err(Error::timed_out(
            "the image didn't arrive from the worker that built it; the project may be out of room for datasets",
        ));
    };
    if let Some(output) = read_failure(context, &key)? {
        return Ok(State::Failed {
            category: Category::InvalidInput,
            reason: reason::truncate(&format!("the build failed: {}", last_line(&output))),
            output: Some(output),
        });
    }

    let built = Built {
        archive: capsid_dataset::stored_path(context.root, &key, ARCHIVE)?,
        origin: Origin::Build {
            context: build.request.context.as_ref().map(BuildContext::to_string),
        },
    };
    let operation = context.images.store_built(
        context.store,
        RequestId::derived(build.id(), "image"),
        build.request.name.clone(),
        built,
    )?;
    match operation.state {
        request::State::Ready { image } => Ok(State::Built { image }),
        request::State::Failed { category, reason } => Err(Error::failure(category, reason)),
        _ => Ok(State::Storing { since }),
    }
}

fn read_failure(context: &Context<'_>, key: &Key) -> Result<Option<String>> {
    let Some(path) = capsid_dataset::stored_path(context.root, key, FAILURE).ignore_not_found()?
    else {
        return Ok(None);
    };
    let output = read_bounded(File::open(path)?, MAX_FAILURE_BYTES)?;
    Ok(Some(String::from_utf8_lossy(&output).into_owned()))
}

fn last_line(output: &str) -> String {
    let line = output.trim_end().lines().last().unwrap_or_default();
    line.strip_prefix(SOLVE_ERROR)
        .unwrap_or(line)
        .chars()
        .filter(|character| !character.is_control())
        .collect()
}
