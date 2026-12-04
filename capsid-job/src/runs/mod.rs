use std::path::Path;

use capsid_database::StoreError;
use capsid_model::{
    Category, InstanceSpec, NamedCreation, NodeId, RequestId, RunSpec, Source, VolumeMount,
    WorkspaceMount,
    api::Creation,
    run::{RunIntent, RunResponse, RunSource, RunStage, State},
};
use capsid_placement::reservation::Footprint;
use capsid_protocol::reason;
use capsid_store::{ControllerStore, NewInstance};

use capsid_artifact::{ArtifactCache, image};
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_network as network;
use capsid_preparation::{
    self as preparation,
    acquisition::{self, Progress, Selection},
    pull,
};
use capsid_template::files;
use capsid_worker::Worker;

pub fn status(store: &ControllerStore, request: RequestId) -> Result<RunResponse, Error> {
    if let Some(creation) = store.get_creation(request)? {
        return Ok(RunResponse::Created(Box::new(creation)));
    }

    let intent = store
        .get_run_intent(request)?
        .ok_or_else(|| Error::not_found("run request not found"))?;
    Ok(RunResponse::Pending(Box::new(intent)))
}

pub fn cancel(store: &mut ControllerStore, request: RequestId) -> Result<RunIntent, Error> {
    if let Some(creation) = store.get_creation(request)? {
        return Err(Error::conflict(format!(
            "run request already created instance {}; use stop on that instance",
            creation.instance.id
        )));
    }
    Ok(store.cancel_run(request)?)
}

fn local_capacity(
    root: &Path,
    worker: &Worker,
    store: &ControllerStore,
    request: RequestId,
    spec: &InstanceSpec,
) -> Result<bool, Error> {
    if fault::run_blocked(root, "run_capacity", request)? {
        return Ok(false);
    }
    match worker.admit_replacement(Footprint::from(spec), &store.list_instances()?) {
        Ok(()) => Ok(true),
        Err(error) if error.category() == Category::Busy => Ok(false),
        Err(error) => Err(error),
    }
}

fn try_create(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    request: RequestId,
    input: NamedCreation,
    spec: InstanceSpec,
    target: Option<NodeId>,
) -> Result<Option<Creation>, Error> {
    if let Some(node) = target {
        worker.validate_image(&spec)?;
        let candidates = match capsid_cluster_registry::placement::placement_candidates(
            store,
            root,
            &Default::default(),
        ) {
            Ok(candidates) => candidates,
            Err(error) if error.category() == Category::Busy => return Ok(None),
            Err(error) => return Err(error),
        };
        return match store.create_instance(
            NewInstance::new(request, spec)
                .run(input)
                .targeted(node, &candidates),
        ) {
            Ok(creation) => Ok(Some(creation)),
            Err(StoreError::Busy(_)) => Ok(None),
            Err(error) => Err(error.into()),
        };
    }

    worker.validate(&spec)?;
    if !local_capacity(root, worker, store, request, &spec)? {
        return Ok(None);
    }

    let creation = store.create_instance(NewInstance::new(request, spec).run(input))?;
    worker.reserve_attempt(&creation.instance)?;
    Ok(Some(creation))
}

pub fn start(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    images: &preparation::Controller,
    request: RequestId,
    run: RunSpec,
    target: Option<NodeId>,
) -> Result<RunResponse, Error> {
    if let Some(response) = replay(store, request, &run, target)? {
        return Ok(response);
    }

    let _guard = ArtifactCache::open(root).try_lock()?;
    let storage = admit(root, worker, store, &run, target)?;
    let image = match &run.launch.source {
        Source::Image(image) => image.clone(),
        Source::Template(template) => {
            let record = store.find_template(template)?;
            let (manifest, mut spec) = files::select(root, &record, &run)?;
            (spec.mounts, spec.workspaces) = storage;
            // A worker fetches the template disk before it launches the instance.
            if target.is_some() {
                worker.validate_image(&spec)?;
            } else {
                worker.validate(&spec)?;
            }

            let source = RunSource::Template {
                template: record.id,
                manifest,
                spec: Box::new(spec),
            };
            return Ok(RunResponse::Pending(Box::new(
                store.begin_run_on(request, run, source, target)?,
            )));
        }
    };
    let selection = acquisition::select(
        images,
        store.project(),
        &image,
        run.launch.runtime,
        run.launch.pull_policy,
        RequestId::new(),
    )?;
    let (image, preparation) = match selection {
        Selection::Ready { preparation, image } => (image, preparation),
        Selection::Pending(source) => {
            return Ok(RunResponse::Pending(Box::new(
                store.begin_run_on(request, run, source, target)?,
            )));
        }
    };
    let mut spec = image::resolve_run(&run, &image.id, &image.defaults)?;
    (spec.mounts, spec.workspaces) = storage;
    let input = NamedCreation {
        run: run.clone(),
        manifest: image.manifest,
    };
    if let Some(creation) = try_create(root, worker, store, request, input, spec, target)? {
        return Ok(RunResponse::Created(Box::new(creation)));
    }

    store.begin_run_on(request, run, RunSource::Preparation { preparation }, target)?;
    let capacity = State::Pending {
        stage: RunStage::Capacity,
    };
    let intent = store.advance_run(request, capacity)?;
    Ok(RunResponse::Pending(Box::new(intent)))
}

fn replay(
    store: &ControllerStore,
    request: RequestId,
    run: &RunSpec,
    target: Option<NodeId>,
) -> Result<Option<RunResponse>, Error> {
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
    root: &Path,
    worker: &Worker,
    store: &ControllerStore,
    run: &RunSpec,
    target: Option<NodeId>,
) -> Result<(Vec<VolumeMount>, Vec<WorkspaceMount>), Error> {
    run.validate()?;
    store.validate_private_attachment(run.launch.private_network.as_ref())?;
    if run.launch.private_network.is_some()
        && let Some(node) = target
    {
        capsid_cluster_registry::placement::require_private_worker(store, root, node)?;
    }

    let mounts = store.resolve_mounts(&run.launch.mounts)?;
    let workspaces = store.resolve_workspaces(&run.launch.workspaces)?;
    if target.is_none() {
        worker.validate_egress(run.launch.egress)?;
        if run.launch.private_network.is_some() {
            network::preflight_private()?;
        }
    }
    Ok((mounts, workspaces))
}

pub fn poll(context: &mut Context<'_>) -> Result<(), Error> {
    let Context {
        root,
        store,
        worker,
        images,
        pulls,
        ..
    } = context;
    let root = *root;
    for intent in store.list_pending_runs()? {
        if store.workload_launch(intent.request_id)? {
            continue;
        }
        match advance(root, worker, store, images, pulls, &intent) {
            Ok(Some(stage)) => {
                store.advance_run(intent.request_id, State::Pending { stage })?;
            }
            Ok(None) => {}
            Err(error)
                if !matches!(error, Error::Store(_)) && error.category() == Category::Busy => {}
            // A launch accepted before the project filled waits for room.
            Err(error) if error.category() == Category::QuotaExceeded => {
                let waiting = State::Pending {
                    stage: RunStage::Quota,
                };
                if intent.state != waiting {
                    store.advance_run(intent.request_id, waiting)?;
                }
            }
            Err(Error::Store(error)) if error.is_infrastructure() => return Err(error.into()),
            Err(error) => {
                store.advance_run(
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

fn advance(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    images: &preparation::Controller,
    pulls: &mut pull::Controller,
    intent: &RunIntent,
) -> Result<Option<RunStage>, Error> {
    if fault::run_blocked(root, "run_accepted", intent.request_id)? {
        return Ok(Some(RunStage::Queued));
    }

    if let RunSource::Template { manifest, spec, .. } = &intent.source {
        let created = try_create(
            root,
            worker,
            store,
            intent.request_id,
            NamedCreation {
                run: intent.run.clone(),
                manifest: manifest.clone(),
            },
            *spec.clone(),
            intent.worker,
        )?;
        return Ok(created.is_none().then_some(RunStage::Capacity));
    }

    let runtime = intent.run.launch.runtime;
    let preparation =
        match acquisition::preparation(images, pulls, intent.project, &intent.source, runtime)? {
            Progress::Ready(preparation) => preparation,
            Progress::Waiting(stage) => return Ok(Some(stage)),
        };
    let image = match acquisition::prepared(images.get(preparation)?)? {
        Progress::Ready(image) => image,
        Progress::Waiting(stage) => return Ok(Some(stage)),
    };
    if fault::run_blocked(root, "run_prepared", intent.request_id)? {
        return Ok(Some(RunStage::Preparing));
    }

    let _guard = ArtifactCache::open(root).try_lock()?;
    let mut spec = image::resolve_run(&intent.run, &image.id, &image.defaults)?;
    spec.mounts = intent.mounts.clone();
    spec.workspaces = intent.workspaces.clone();
    let created = try_create(
        root,
        worker,
        store,
        intent.request_id,
        NamedCreation {
            run: intent.run.clone(),
            manifest: image.manifest,
        },
        spec,
        intent.worker,
    )?;
    Ok(created.is_none().then_some(RunStage::Capacity))
}

#[cfg(test)]
mod tests;
