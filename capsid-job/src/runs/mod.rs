use capsid_artifact::ArtifactCache;
use capsid_cluster_registry::placement::require_private_worker;
use capsid_controller::{Context, Destination};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    Category, InstanceSpec, NamedCreation, NodeId, RequestId, RunSpec, Source, Validate,
    VolumeMount, WorkspaceMount,
    api::Creation,
    placement::Blocked,
    run::{RunIntent, RunResponse, RunSource, RunStage, State},
};
use capsid_network as network;
use capsid_preparation::acquisition::{self, Progress, Selection};
use capsid_protocol::reason;
use capsid_store::{ControllerStore, NewInstance};
use capsid_template::files;

pub fn status(store: &ControllerStore, request: RequestId) -> Result<RunResponse> {
    if let Some(creation) = store.get_creation(request)? {
        return Ok(RunResponse::Created(Box::new(creation)));
    }

    let intent = store
        .get_run_intent(request)?
        .ok_or_else(|| Error::not_found("run request not found"))?;
    Ok(RunResponse::Pending(Box::new(intent)))
}

pub fn cancel(store: &mut ControllerStore, request: RequestId) -> Result<RunIntent> {
    if let Some(creation) = store.get_creation(request)? {
        return Err(Error::conflict(format!(
            "run request already created instance {}; use stop on that instance",
            creation.instance.id
        )));
    }
    Ok(store.cancel_run(request)?)
}

enum Attempt {
    Created(Box<Creation>),

    // No host or worker has room yet; the run waits in its capacity stage.
    Waiting(Blocked),
}

// Busy before the instance is stored means no host or worker has room yet;
// a Busy after the commit, such as from the worker journal, is a failure.
fn try_create(
    context: &mut Context<'_>,
    request: RequestId,
    input: NamedCreation,
    spec: InstanceSpec,
    target: Option<NodeId>,
) -> Result<Attempt> {
    let destination = match target {
        Some(node) => Destination::Worker(node),
        None if fault::run_blocked(context.root, "run_capacity", request)? => {
            return Ok(Attempt::Waiting(Blocked::new(
                "run capacity is busy (injected)",
                None,
            )));
        }
        None => Destination::Local,
    };
    match context.create_instance(NewInstance::new(request, spec).run(input), destination) {
        Ok(creation) => Ok(Attempt::Created(Box::new(creation))),
        Err(error)
            if error.category() == Category::Busy
                && context.store.get_creation(request)?.is_none() =>
        {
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
    run: RunSpec,
    target: Option<NodeId>,
) -> Result<RunResponse> {
    if let Some(response) = replay(context.store, request, &run, target)? {
        return Ok(response);
    }

    let _guard = ArtifactCache::open(context.root).try_lock()?;
    let storage = admit(context, &run, target)?;
    let image = match &run.launch.source {
        Source::Image(image) => image.clone(),
        Source::Template(template) => {
            let record = context.store.find_template(template)?;
            let (manifest, mut spec) = files::select(context.root, &record, &run)?;
            (spec.mounts, spec.workspaces) = storage;
            // A worker fetches the template disk before it launches the instance.
            if target.is_some() {
                context.worker.validate_image(&spec)?;
            } else {
                context.worker.validate(&spec)?;
            }

            let source = RunSource::Template {
                template: record.id,
                manifest,
                spec: Box::new(spec),
            };
            return Ok(RunResponse::Pending(Box::new(
                context.store.begin_run_on(request, run, source, target)?,
            )));
        }
    };
    let lineage = context.store.lineage(context.store.project())?;
    let selection = acquisition::select(
        context.images,
        &lineage,
        &image,
        run.launch.runtime,
        run.launch.pull_policy,
        RequestId::new(),
    )?;
    let (image, preparation) = match selection {
        Selection::Ready { preparation, image } => (image, preparation),
        Selection::Pending(source) => {
            return Ok(RunResponse::Pending(Box::new(
                context.store.begin_run_on(request, run, source, target)?,
            )));
        }
    };
    let mut spec = run.resolve(&image.id, &image.defaults)?;
    (spec.mounts, spec.workspaces) = storage;
    let input = NamedCreation {
        run: run.clone(),
        manifest: image.manifest,
    };
    let blocked = match try_create(context, request, input, spec, target)? {
        Attempt::Created(creation) => return Ok(RunResponse::Created(creation)),
        Attempt::Waiting(blocked) => blocked,
    };

    context
        .store
        .begin_run_on(request, run, RunSource::Preparation { preparation }, target)?;
    let capacity = State::Pending {
        stage: RunStage::Capacity,
        blocked: Some(blocked),
    };
    let intent = context.store.advance_run(request, capacity)?;
    Ok(RunResponse::Pending(Box::new(intent)))
}

fn replay(
    store: &ControllerStore,
    request: RequestId,
    run: &RunSpec,
    target: Option<NodeId>,
) -> Result<Option<RunResponse>> {
    if let Some(creation) = store.replay_create_run(request, run)? {
        if creation.instance.worker != target {
            return Err(Error::conflict("run request belongs to another worker"));
        }
        return Ok(Some(RunResponse::Created(Box::new(creation))));
    }

    if let Some(intent) = store.get_run_intent(request)? {
        if intent.run != *run || intent.worker != target {
            return Err(Error::conflict(
                "run request was already accepted with different creation input",
            ));
        }
        return Ok(Some(RunResponse::Pending(Box::new(intent))));
    }
    Ok(None)
}

// Validates a new run and resolves its volume and workspace mounts.
fn admit(
    context: &Context<'_>,
    run: &RunSpec,
    target: Option<NodeId>,
) -> Result<(Vec<VolumeMount>, Vec<WorkspaceMount>)> {
    run.validate()?;
    context
        .store
        .validate_private_attachment(run.launch.private_network.as_ref())?;
    if run.launch.private_network.is_some()
        && let Some(node) = target
    {
        require_private_worker(context.store, context.root, node)?;
    }

    let mounts = context.store.resolve_mounts(&run.launch.mounts)?;
    let workspaces = context.store.resolve_workspaces(&run.launch.workspaces)?;
    if target.is_none() {
        context.worker.validate_egress(run.launch.egress)?;
        if run.launch.private_network.is_some() {
            network::preflight_private()?;
        }
    }
    Ok((mounts, workspaces))
}

pub fn poll(context: &mut Context<'_>) -> Result<()> {
    for intent in context.store.list_pending_runs()? {
        if context.store.workload_launch(intent.request_id)? {
            continue;
        }
        match advance(context, &intent) {
            Ok(Some(state)) => {
                if intent.state != state {
                    context.store.advance_run(intent.request_id, state)?;
                }
            }
            Ok(None) => {}
            Err(error) if error.is_infrastructure() => return Err(error),
            Err(error) if error.category() == Category::Busy => {}
            // A launch accepted before the project filled waits for room.
            Err(error) if error.category() == Category::QuotaExceeded => {
                let waiting = State::Pending {
                    stage: RunStage::Quota,
                    blocked: Some(error.blocked()),
                };
                if intent.state != waiting {
                    context.store.advance_run(intent.request_id, waiting)?;
                }
            }
            Err(error) => {
                context.store.advance_run(
                    intent.request_id,
                    State::Failed {
                        reason: reason::of(&error),
                    },
                )?;
            }
        }
    }
    Ok(())
}

fn advance(context: &mut Context<'_>, intent: &RunIntent) -> Result<Option<State>> {
    if fault::run_blocked(context.root, "run_accepted", intent.request_id)? {
        return Ok(Some(pending(RunStage::Queued)));
    }

    if let RunSource::Template { manifest, spec, .. } = &intent.source {
        let input = NamedCreation {
            run: intent.run.clone(),
            manifest: manifest.clone(),
        };
        let attempt = try_create(
            context,
            intent.request_id,
            input,
            *spec.clone(),
            intent.worker,
        )?;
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
    if fault::run_blocked(context.root, "run_prepared", intent.request_id)? {
        return Ok(Some(pending(RunStage::Preparing)));
    }

    let _guard = ArtifactCache::open(context.root).try_lock()?;
    let mut spec = intent.run.resolve(&image.id, &image.defaults)?;
    spec.mounts = intent.mounts.clone();
    spec.workspaces = intent.workspaces.clone();
    let input = NamedCreation {
        run: intent.run.clone(),
        manifest: image.manifest,
    };
    let attempt = try_create(context, intent.request_id, input, spec, intent.worker)?;
    Ok(capacity(attempt))
}

// The state of a run after it tried to create its instance: none once the
// instance exists, or waiting for capacity with the reason.
fn capacity(attempt: Attempt) -> Option<State> {
    match attempt {
        Attempt::Created(_) => None,
        Attempt::Waiting(blocked) => Some(State::Pending {
            stage: RunStage::Capacity,
            blocked: Some(blocked),
        }),
    }
}

#[cfg(test)]
mod tests;
