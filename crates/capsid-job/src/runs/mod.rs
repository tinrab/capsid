use capsid_controller::{Context, LaunchImage};
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    InstanceSpec, RequestId, RunSpec, Validate, VolumeMount, WorkspaceMount,
    api::Creation,
    placement::Blocked,
    run::{RunIntent, RunResponse, RunSource, RunStage, State},
    time::UnixMillis,
};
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
    run: RunSpec,
    spec: InstanceSpec,
) -> Result<Attempt> {
    if fault::blocked(context.root, "run_capacity", request)? {
        return Ok(Attempt::Waiting(Blocked::new(
            "run capacity is busy (injected)",
            None,
        )));
    }

    match context.create_instance(NewInstance::new(request, spec, context.wall).run(run)) {
        Ok(creation) => Ok(Attempt::Created(Box::new(creation))),
        Err(error) if error.is_busy() && context.store.get_creation(request)?.is_none() => {
            Ok(Attempt::Waiting(error.blocked()))
        }
        Err(error) => Err(error),
    }
}

pub fn start(
    context: &mut Context<'_>,
    request: RequestId,
    mut run: RunSpec,
) -> Result<RunResponse> {
    context.store.resolve_launch(&mut run.launch)?;
    if let Some(response) = replay(context.store, request, &run)? {
        return Ok(response);
    }

    let storage = admit(context, &run)?;
    let project = context.store.project();
    let Some(image) = context.stored_image(project, &run.launch)? else {
        let source = RunSource::Awaited {
            request: RequestId::new(),
        };
        let intent = context
            .store
            .begin_run(request, run, source, context.wall)?;
        return Ok(RunResponse::Pending(Box::new(intent)));
    };
    let mut spec = run.resolve(&image)?;
    (spec.mounts, spec.workspaces) = storage;
    let blocked = match try_create(context, request, run.clone(), spec.clone())? {
        Attempt::Created(creation) => return Ok(RunResponse::Created(creation)),
        Attempt::Waiting(blocked) => blocked,
    };

    let source = RunSource::Resolved {
        spec: Box::new(spec.clone()),
    };
    context
        .store
        .begin_run(request, run, source, context.wall)?;
    let intent = context
        .store
        .hold_run(request, spec, blocked, context.wall)?;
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
            Ok(()) => {}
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

fn advance(context: &mut Context<'_>, intent: &RunIntent) -> Result<()> {
    let request = intent.request_id;
    if fault::blocked(context.root, "run_accepted", request)? {
        return reach(context, intent, RunStage::Queued);
    }

    let spec = match &intent.source {
        RunSource::Resolved { spec } => InstanceSpec::clone(spec),
        RunSource::Awaited { request: pull } => {
            let launch = &intent.run.launch;
            let image = match context.launch_image(intent.project, launch, *pull)? {
                LaunchImage::Ready(image) => image,
                LaunchImage::Waiting(stage) => return reach(context, intent, stage),
            };
            if fault::blocked(context.root, "run_prepared", request)? {
                return reach(context, intent, RunStage::Checking);
            }

            let mut spec = intent.run.resolve(&image)?;
            spec.mounts.clone_from(&intent.mounts);
            spec.workspaces.clone_from(&intent.workspaces);
            spec
        }
    };
    if let Attempt::Waiting(blocked) =
        try_create(context, request, intent.run.clone(), spec.clone())?
    {
        context
            .store
            .hold_run(request, spec, blocked, context.wall)?;
    }
    Ok(())
}

fn reach(context: &mut Context<'_>, intent: &RunIntent, stage: RunStage) -> Result<()> {
    let state = State::Pending {
        stage,
        blocked: None,
    };
    if intent.state != state {
        context
            .store
            .advance_run(intent.request_id, state, context.wall)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
