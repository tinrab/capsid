use capsid_artifact::ArtifactCache;
use capsid_controller::Context;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    InstanceSpec, NamedCreation, RequestId, RunSpec, Validate, VolumeMount, WorkspaceMount,
    api::Creation,
    placement::Blocked,
    run::{RunIntent, RunResponse, RunSource, RunStage, State},
    time::UnixMillis,
};
use capsid_preparation::acquisition::{self, Progress, Selection};
use capsid_protocol::reason;
use capsid_store::{ControllerStore, NewInstance};

pub fn status(store: &ControllerStore, request: RequestId) -> Result<RunResponse> {
    if let Some(creation) = store.get_creation(request)? {
        return Ok(RunResponse::Created(Box::new(creation)));
    }

    let intent = store
        .get_run_intent(request)?
        .ok_or_else(|| Error::not_found("run request not found"))?;
    Ok(RunResponse::Pending(Box::new(intent)))
}

pub fn cancel(
    store: &mut ControllerStore,
    request: RequestId,
    now: UnixMillis,
) -> Result<RunIntent> {
    if let Some(creation) = store.get_creation(request)? {
        return Err(Error::conflict(format!(
            "run request already created instance {}; use stop on that instance",
            creation.instance.id
        )));
    }
    Ok(store.cancel_run(request, now)?)
}

enum Attempt {
    Created(Box<Creation>),

    // No worker has room yet; the run waits in its capacity stage.
    Waiting(Blocked),
}

// Busy before the instance is stored means no worker has room yet; a
// Busy after the commit is a failure.
fn try_create(
    context: &mut Context<'_>,
    request: RequestId,
    input: NamedCreation,
    spec: InstanceSpec,
) -> Result<Attempt> {
    if fault::blocked(context.root, "run_capacity", request)? {
        return Ok(Attempt::Waiting(Blocked::new(
            "run capacity is busy (injected)",
            None,
        )));
    }

    match context.create_instance(NewInstance::new(request, spec, context.wall).run(input)) {
        Ok(creation) => Ok(Attempt::Created(Box::new(creation))),
        Err(error) if error.is_busy() && context.store.get_creation(request)?.is_none() => {
            Ok(Attempt::Waiting(error.blocked()))
        }
        Err(error) => Err(error),
    }
}

fn pending(stage: RunStage) -> State {
    State::Pending {
        stage,
        blocked: None,
    }
}

pub fn start(
    context: &mut Context<'_>,
    request: RequestId,
    mut run: RunSpec,
) -> Result<RunResponse> {
    context.store.resolve_private_network(&mut run.launch)?;
    if let Some(response) = replay(context.store, request, &run)? {
        return Ok(response);
    }

    let _guard = ArtifactCache::open(context.root).try_lock()?;
    let storage = admit(context, &run)?;
    let lineage = context.store.lineage(context.store.project())?;
    let selection = acquisition::select(
        context.images,
        &lineage,
        &run.launch.image,
        run.launch.runtime,
        run.launch.pull_policy.unwrap_or_default(),
        RequestId::new(),
    )?;
    let (image, preparation) = match selection {
        Selection::Ready { preparation, image } => (image, preparation),
        Selection::Pending(source) => {
            return Ok(RunResponse::Pending(Box::new(context.store.begin_run(
                request,
                run,
                source,
                context.wall,
            )?)));
        }
    };
    let mut spec = run.resolve(&image)?;
    (spec.mounts, spec.workspaces) = storage;
    let input = NamedCreation {
        run: run.clone(),
        manifest: image.manifest,
    };
    let blocked = match try_create(context, request, input, spec)? {
        Attempt::Created(creation) => return Ok(RunResponse::Created(creation)),
        Attempt::Waiting(blocked) => blocked,
    };

    context.store.begin_run(
        request,
        run,
        RunSource::Preparation { preparation },
        context.wall,
    )?;
    let intent = context
        .store
        .advance_run(request, waiting(blocked), context.wall)?;
    Ok(RunResponse::Pending(Box::new(intent)))
}

fn replay(
    store: &ControllerStore,
    request: RequestId,
    run: &RunSpec,
) -> Result<Option<RunResponse>> {
    if let Some(creation) = store.replay_create_run(request, run)? {
        return Ok(Some(RunResponse::Created(Box::new(creation))));
    }

    if let Some(intent) = store.get_run_intent(request)? {
        if intent.run != *run {
            return Err(Error::conflict(
                "run request was already accepted with different creation input",
            ));
        }
        return Ok(Some(RunResponse::Pending(Box::new(intent))));
    }
    Ok(None)
}

// Validates a new run and resolves its volume and workspace mounts.
fn admit(context: &Context<'_>, run: &RunSpec) -> Result<(Vec<VolumeMount>, Vec<WorkspaceMount>)> {
    run.validate()?;
    context
        .store
        .validate_private_attachment(run.launch.private_attachment()?.as_ref())?;
    let mounts = context
        .store
        .resolve_mounts(run.launch.runtime, &run.launch.mounts)?;
    let workspaces = context.store.resolve_workspaces(&run.launch.workspaces)?;
    Ok((mounts, workspaces))
}

// Runs that wait for room are tried again when there may be some.
pub fn poll(context: &mut Context<'_>, room: bool) -> Result<()> {
    for intent in context.store.list_pending_runs()? {
        if !room
            && matches!(
                intent.state,
                State::Pending {
                    stage: RunStage::Capacity | RunStage::Quota,
                    ..
                }
            )
        {
            continue;
        }

        if context.store.is_workload_launch(intent.request_id)? {
            continue;
        }
        match advance(context, &intent) {
            Ok(Some(state)) => {
                if intent.state != state {
                    context
                        .store
                        .advance_run(intent.request_id, state, context.wall)?;
                }
            }
            Ok(None) => {}
            Err(error) if error.is_infrastructure() => return Err(error),
            Err(error) if error.is_busy() => {}
            // A launch accepted before the project filled waits for room.
            Err(error) if error.category() == Category::QuotaExceeded => {
                let waiting = State::Pending {
                    stage: RunStage::Quota,
                    blocked: Some(error.blocked()),
                };
                if intent.state != waiting {
                    context
                        .store
                        .advance_run(intent.request_id, waiting, context.wall)?;
                }
            }
            Err(error) => {
                context.store.advance_run(
                    intent.request_id,
                    State::Failed {
                        reason: reason::of(&error),
                    },
                    context.wall,
                )?;
            }
        }
    }
    Ok(())
}

fn advance(context: &mut Context<'_>, intent: &RunIntent) -> Result<Option<State>> {
    if fault::blocked(context.root, "run_accepted", intent.request_id)? {
        return Ok(Some(pending(RunStage::Queued)));
    }

    if let RunSource::Resolved { manifest, spec } = &intent.source {
        let input = NamedCreation {
            run: intent.run.clone(),
            manifest: manifest.clone(),
        };
        let attempt = try_create(context, intent.request_id, input, *spec.clone())?;
        return Ok(capacity(attempt));
    }

    let runtime = intent.run.launch.runtime;
    let preparation = match acquisition::preparation(
        context.images,
        context.pulls,
        intent.project,
        &intent.source,
        runtime,
    )? {
        Progress::Ready(preparation) => preparation,
        Progress::Waiting(stage) => return Ok(Some(pending(stage))),
    };
    let image = match acquisition::prepared(context.images.find(preparation)?)? {
        Progress::Ready(image) => image,
        Progress::Waiting(stage) => return Ok(Some(pending(stage))),
    };
    if fault::blocked(context.root, "run_prepared", intent.request_id)? {
        return Ok(Some(pending(RunStage::Preparing)));
    }

    let _guard = ArtifactCache::open(context.root).try_lock()?;
    let mut spec = intent.run.resolve(&image)?;
    spec.mounts.clone_from(&intent.mounts);
    spec.workspaces.clone_from(&intent.workspaces);
    let input = NamedCreation {
        run: intent.run.clone(),
        manifest: image.manifest,
    };
    let attempt = try_create(context, intent.request_id, input, spec)?;
    Ok(capacity(attempt))
}

// The state of a run after it tried to create its instance: none once the
// instance exists, or waiting for capacity with the reason.
fn capacity(attempt: Attempt) -> Option<State> {
    match attempt {
        Attempt::Created(_) => None,
        Attempt::Waiting(blocked) => Some(waiting(blocked)),
    }
}

fn waiting(blocked: Blocked) -> State {
    State::Pending {
        stage: RunStage::Capacity,
        blocked: Some(blocked),
    }
}

#[cfg(test)]
mod tests;
