use std::{io, path::Path};

use cell_protocol::image::ImageFailure;
use serde::{Deserialize, Serialize};

use crate::{
    cluster::{self, private_services},
    controller::Context,
    domain::{
        InstanceId, InstanceSpec, NamedCreation, NodeId, PreparationId, PullPolicy, RequestId,
        RunSpec, Source, TemplateId, VolumeMount, WorkspaceMount,
    },
    error::{Category, Error},
    fault,
    host::IgnoreNotFound,
    image,
    preparation::{Availability, Images, PreparationState},
    pruning::Roots,
    pull::{self, PullRequest, PullState},
    storage::ArtifactCache,
    store::{ControllerStore, Creation, NewInstance, StoreError},
    template::files,
    worker::{Worker, admission::Footprint},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunSource {
    Template {
        template: TemplateId,

        manifest: cell_protocol::ContentDigest,

        spec: Box<InstanceSpec>,
    },

    Registry {
        reference: cell_registry::RegistryReference,

        pull_request: RequestId,
    },

    Preparation {
        preparation: PreparationId,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStage {
    Capacity,

    Queued,

    Resolving,

    Transferring,

    Preparing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RunState {
    Pending { stage: RunStage },

    Created { instance: InstanceId },

    Failed { reason: String },

    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunIntent {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<WorkspaceMount>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<VolumeMount>,

    pub request_id: RequestId,

    pub run: RunSpec,

    pub source: RunSource,

    pub state: RunState,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
pub enum RunResponse {
    Created(Box<Creation>),

    Pending(Box<RunIntent>),
}

pub(crate) fn status(store: &ControllerStore, request: RequestId) -> Result<RunResponse, Error> {
    if let Some(creation) = store.get_creation(request)? {
        return Ok(RunResponse::Created(Box::new(creation)));
    }

    let intent = store
        .get_run_intent(request)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "run request not found"))?;
    Ok(RunResponse::Pending(Box::new(intent)))
}

pub(crate) fn cancel(store: &mut ControllerStore, request: RequestId) -> Result<RunIntent, Error> {
    if let Some(creation) = store.get_creation(request)? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "run request already created instance {}; use stop on that instance",
                creation.instance.id
            ),
        )
        .into());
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
        let candidates = match cluster::placement_candidates(root, &Default::default()) {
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

pub(crate) fn start(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    images: &Images,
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
            if target.is_some() {
                return Err(io::Error::other(
                    "filesystem templates currently support local standalone runs only",
                )
                .into());
            }

            let record = store.find_template(template)?;
            let (manifest, mut spec) = files::select(root, &record, &run)?;
            (spec.mounts, spec.workspaces) = storage;
            worker.validate(&spec)?;
            let source = RunSource::Template {
                template: record.id,
                manifest,
                spec: Box::new(spec),
            };
            return Ok(RunResponse::Pending(Box::new(
                store.begin_run(request, run, source)?,
            )));
        }
    };
    let entry = match images.lookup(&image, Some(run.launch.runtime)) {
        Ok(entry) => entry,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if run.launch.pull_policy == PullPolicy::Never {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "image is not cached and pull policy is never; use cell pull or --pull missing",
                )
                .into());
            }

            images.require_assets()?;
            let source = RunSource::Registry {
                reference: image.parse().map_err(io::Error::other)?,
                pull_request: RequestId::new(),
            };
            return Ok(RunResponse::Pending(Box::new(
                store.begin_run_on(request, run, source, target)?,
            )));
        }
        Err(error) => return Err(error.into()),
    };
    let preparation = entry.preparation.id;
    let image = match entry.preparation.state {
        PreparationState::Ready { image, .. }
            if entry.preparation.availability == Availability::Available =>
        {
            image
        }
        PreparationState::Queued | PreparationState::Preparing { .. } => {
            let source = RunSource::Preparation { preparation };
            return Ok(RunResponse::Pending(Box::new(
                store.begin_run_on(request, run, source, target)?,
            )));
        }
        PreparationState::Failed { reason, category } => {
            return Err(io::Error::other(ImageFailure { reason, category }).into());
        }
        PreparationState::Unknown { reason } => {
            return Err(io::Error::other(format!(
                "selected image preparation is unavailable: {reason}"
            ))
            .into());
        }
        PreparationState::Ready { .. } => {
            return Err(io::Error::other(
                "selected image cache was evicted; use a fresh pull or import request",
            )
            .into());
        }
    };
    let mut spec =
        image::resolve_run(&run, &image.id, &image.defaults).map_err(io::Error::other)?;
    (spec.mounts, spec.workspaces) = storage;
    let input = NamedCreation {
        run: run.clone(),
        manifest: image.manifest,
    };
    if let Some(creation) = try_create(root, worker, store, request, input, spec, target)? {
        return Ok(RunResponse::Created(Box::new(creation)));
    }

    store.begin_run_on(request, run, RunSource::Preparation { preparation }, target)?;
    let capacity = RunState::Pending {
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
        private_services::require(root, node)?;
    }

    let mounts = store.resolve_mounts(&run.launch.mounts)?;
    let workspaces = store.resolve_workspaces(&run.launch.workspaces)?;
    if target.is_none() {
        worker.validate_egress(run.launch.egress)?;
        if run.launch.private_network.is_some() {
            crate::netns::preflight_private()?;
        }
    }
    Ok((mounts, workspaces))
}

pub(crate) fn poll(
    context: &mut Context<'_>,
    images: &Images,
    pulls: &mut pull::Controller,
) -> Result<(), Error> {
    let Context {
        root,
        store,
        worker,
        ..
    } = context;
    let root = *root;
    for intent in store.list_pending_runs()? {
        if store.workload_launch(intent.request_id)? {
            continue;
        }
        match advance(root, worker, store, images, pulls, &intent) {
            Ok(Some(stage)) => {
                store.advance_run(intent.request_id, RunState::Pending { stage })?;
            }
            Ok(None) => {}
            Err(error)
                if !matches!(error, Error::Store(_)) && error.category() == Category::Busy => {}
            Err(Error::Store(error @ StoreError::Sqlite(_)))
            | Err(Error::Store(error @ StoreError::Json(_)))
            | Err(Error::Store(error @ StoreError::Io(_)))
            | Err(Error::Store(error @ StoreError::Authority(_))) => return Err(error.into()),
            Err(error) => {
                store.advance_run(
                    intent.request_id,
                    RunState::Failed {
                        reason: error.to_string(),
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
    images: &Images,
    pulls: &mut pull::Controller,
    intent: &RunIntent,
) -> Result<Option<RunStage>, Error> {
    if fault::run_blocked(root, "run_accepted", intent.request_id)? {
        return Ok(Some(RunStage::Queued));
    }

    let preparation = match &intent.source {
        RunSource::Template { manifest, spec, .. } => {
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
                None,
            )?;
            return Ok(created.is_none().then_some(RunStage::Capacity));
        }
        RunSource::Preparation { preparation } => *preparation,
        RunSource::Registry {
            reference,
            pull_request,
        } => {
            let pull = pulls.start(
                PullRequest {
                    request_id: *pull_request,
                    reference: reference.clone(),
                    runtime: intent.run.launch.runtime,
                },
                images,
            )?;
            match pull.state {
                PullState::Queued { .. } => return Ok(Some(RunStage::Queued)),
                PullState::Resolving => return Ok(Some(RunStage::Resolving)),
                PullState::Transferring => return Ok(Some(RunStage::Transferring)),
                PullState::Preparing => return Ok(Some(RunStage::Preparing)),
                PullState::Failed { reason, category } => {
                    return Err(io::Error::other(
                        category.diagnostic("image acquisition", &reason),
                    )
                    .into());
                }
                PullState::Ready => pull.preparation.ok_or_else(|| {
                    io::Error::other("completed pull has no preparation identity")
                })?,
            }
        }
    };
    let prepared = images.get(preparation)?;
    let image = match prepared.state {
        PreparationState::Ready { image, .. }
            if prepared.availability == Availability::Available =>
        {
            image
        }
        PreparationState::Queued | PreparationState::Preparing { .. } => {
            return Ok(Some(RunStage::Preparing));
        }
        PreparationState::Failed { reason, category } => {
            return Err(io::Error::other(category.diagnostic("image preparation", &reason)).into());
        }
        PreparationState::Unknown { reason } => {
            return Err(
                io::Error::other(format!("image preparation is unavailable: {reason}")).into(),
            );
        }
        PreparationState::Ready { .. } => {
            return Err(
                io::Error::other("pinned image was evicted before instance creation").into(),
            );
        }
    };
    if fault::run_blocked(root, "run_prepared", intent.request_id)? {
        return Ok(Some(RunStage::Preparing));
    }

    let _guard = ArtifactCache::open(root).try_lock()?;
    let mut spec =
        image::resolve_run(&intent.run, &image.id, &image.defaults).map_err(io::Error::other)?;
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

pub(crate) fn cache_roots(
    root: &Path,
    intents: &[RunIntent],
    images: &Images,
    roots: &mut Roots,
) -> io::Result<()> {
    let connection = if intents
        .iter()
        .any(|intent| matches!(intent.source, RunSource::Registry { .. }))
    {
        Some(
            rusqlite::Connection::open_with_flags(
                root.join("pulls.db"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .map_err(io::Error::other)?,
        )
    } else {
        None
    };
    for intent in intents {
        let preparation = match &intent.source {
            RunSource::Template { spec, .. } => {
                roots.images.insert(spec.image.clone());
                None
            }
            RunSource::Preparation { preparation } => Some(*preparation),
            RunSource::Registry { pull_request, .. } => {
                let connection = connection
                    .as_ref()
                    .ok_or_else(|| io::Error::other("registry state connection is missing"))?;
                pull::get(connection, *pull_request)
                    .ignore_not_found()?
                    .and_then(|pull| pull.preparation)
            }
        };
        if let Some(id) = preparation {
            let prepared = images.get(id)?;
            roots.preparations.push((prepared.id, prepared.attempt));
            if let PreparationState::Ready { image, .. } = prepared.state {
                roots.images.insert(image.id);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
