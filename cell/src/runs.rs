//! Durable source acquisition before committing an application instance.

use std::{io, path::Path};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    domain::{
        NamedCreation, PullPolicy, RequestId, RunIntent, RunSource, RunSpec, RunStage, RunState,
    },
    image,
    preparation::{Availability, ImageJobs, PreparationState},
    pruning::Roots,
    pull::{PullJobs, PullRequest, PullState},
    storage::ArtifactCache,
    store::{ControllerStore, Creation, StoreError},
    worker::Worker,
};

/// Cached launches retain their original response; missing sources have a parent
/// request until an instance and its creation operation can be committed.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
pub enum RunResponse {
    /// The durable application instance and original creation operation.
    Created(Box<Creation>),
    /// Source preparation, cancellation, or a failure before instance creation.
    Pending(Box<RunIntent>),
}

/// Boundary failures preserve controller conflicts and cache-busy responses.
#[derive(Debug, Error)]
pub(crate) enum RunError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

pub(crate) fn status(store: &ControllerStore, request: RequestId) -> Result<RunResponse, RunError> {
    if let Some(creation) = store.creation(request)? {
        return Ok(RunResponse::Created(Box::new(creation)));
    }
    let intent = store
        .run_intent(request)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "run request not found"))?;
    Ok(RunResponse::Pending(Box::new(intent)))
}

pub(crate) fn cancel(
    store: &mut ControllerStore,
    request: RequestId,
) -> Result<RunIntent, RunError> {
    if let Some(creation) = store.creation(request)? {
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

pub(crate) fn start(
    root: &Path,
    worker: &Worker,
    store: &mut ControllerStore,
    images: &ImageJobs,
    request: RequestId,
    run: RunSpec,
    target: Option<crate::domain::NodeId>,
) -> Result<RunResponse, RunError> {
    if let Some(creation) = store.creation_for_run(request, &run)? {
        if creation.instance.worker != target {
            return Err(
                StoreError::Conflict("run request belongs to another worker".into()).into(),
            );
        }
        return Ok(RunResponse::Created(Box::new(creation)));
    }
    if let Some(intent) = store.run_intent(request)? {
        if intent.run != run || intent.worker != target {
            return Err(StoreError::Conflict(
                "run request was already accepted with different creation input".into(),
            )
            .into());
        }
        return Ok(RunResponse::Pending(Box::new(intent)));
    }
    let _guard = ArtifactCache::open(root).try_lock()?;
    run.validate()?;
    store.validate_private_attachment(run.private_network.as_ref())?;
    if run.private_network.is_some()
        && let Some(node) = target
    {
        crate::cluster::private_services::require(root, node)?;
    }
    let mounts = store.resolve_mounts(&run.mounts)?;
    let workspaces = store.resolve_workspaces(&run.workspaces)?;
    if target.is_none() {
        worker.validate_egress(run.egress)?;
        if run.private_network.is_some() {
            crate::egress::preflight_private()?;
        }
    }
    if let Some(template) = &run.template {
        if target.is_some() {
            return Err(io::Error::other(
                "filesystem templates currently support local standalone runs only",
            )
            .into());
        }
        let record = store.template(template)?;
        if record.state != crate::template::State::Ready {
            return Err(
                StoreError::Conflict("template is not ready or is being deleted".into()).into(),
            );
        }
        let image = crate::template::files::image(root, &record.image)?;
        let mut spec = record.resolve(&run, &image)?;
        spec.mounts = mounts;
        spec.workspaces = workspaces;
        worker.validate(&spec)?;
        let manifest = cell_image::ContentDigest::read(crate::checkpoint::open_file(
            &crate::template::files::directory(root, record.id).join("manifest.json"),
        )?)?;
        let source = RunSource::Template {
            template: record.id,
            manifest,
            spec: Box::new(spec),
        };
        return Ok(RunResponse::Pending(Box::new(
            store.begin_run(request, run, source)?,
        )));
    }
    let source = match images.lookup(&run.image) {
        Ok(entry) => match entry.preparation.state {
            PreparationState::Ready { image, .. }
                if entry.preparation.availability == Availability::Available =>
            {
                let mut spec = image::resolve_run(&run, &image.id, &image.defaults)
                    .map_err(io::Error::other)?;
                spec.mounts = mounts;
                spec.workspaces = workspaces;
                if target.is_some() {
                    worker.validate_image(&spec)?;
                } else {
                    worker.validate(&spec)?;
                }
                return Ok(RunResponse::Created(Box::new(store.create_run_on(
                    request,
                    NamedCreation {
                        run,
                        manifest: image.manifest,
                    },
                    spec,
                    target,
                )?)));
            }
            PreparationState::Queued | PreparationState::Preparing { .. } => {
                RunSource::Preparation {
                    preparation: entry.preparation.id,
                }
            }
            PreparationState::Failed { reason, category } => {
                return Err(io::Error::other(cell_image::failure::ImageFailure {
                    reason,
                    category,
                })
                .into());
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
        },
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if run.pull_policy == PullPolicy::Never {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "image is not cached and pull policy is never; use cell pull or --pull missing",
                )
                .into());
            }
            images.require_assets()?;
            RunSource::Registry {
                reference: run.image.parse().map_err(io::Error::other)?,
                pull_request: RequestId::new(),
            }
        }
        Err(error) => return Err(error.into()),
    };
    Ok(RunResponse::Pending(Box::new(
        store.begin_run_on(request, run, source, target)?,
    )))
}

pub(crate) fn poll(
    root: &Path,
    worker: &Worker,
    store: &mut ControllerStore,
    images: &ImageJobs,
    pulls: &mut PullJobs,
) -> Result<(), RunError> {
    for intent in store.pending_runs()? {
        if store.workload_launch(intent.request_id)? {
            continue;
        }
        match advance(root, worker, store, images, pulls, &intent) {
            Ok(Some(stage)) => {
                store.advance_run(intent.request_id, RunState::Pending { stage })?;
            }
            Ok(None) => {}
            Err(RunError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(RunError::Store(error @ StoreError::Sqlite(_)))
            | Err(RunError::Store(error @ StoreError::Json(_)))
            | Err(RunError::Store(error @ StoreError::Io(_)))
            | Err(RunError::Store(error @ StoreError::Authority(_))) => return Err(error.into()),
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
    worker: &Worker,
    store: &mut ControllerStore,
    images: &ImageJobs,
    pulls: &mut PullJobs,
    intent: &RunIntent,
) -> Result<Option<RunStage>, RunError> {
    if crate::fault::run_blocked(root, "run_accepted", intent.request_id)? {
        return Ok(Some(RunStage::Queued));
    }
    let preparation = match &intent.source {
        RunSource::Template { manifest, spec, .. } => {
            if crate::fault::run_blocked(root, "run_capacity", intent.request_id)? {
                return Ok(Some(RunStage::Capacity));
            }
            let all = store.list()?;
            if let Err(error) = worker.admit_replacement(
                &spec.resources,
                spec.egress,
                spec.private_network.is_some(),
                &all,
            ) {
                if error.kind() == io::ErrorKind::WouldBlock {
                    return Ok(Some(RunStage::Capacity));
                }
                return Err(error.into());
            }
            worker.validate(spec)?;
            store.create_run(
                intent.request_id,
                NamedCreation {
                    run: intent.run.clone(),
                    manifest: manifest.clone(),
                },
                *spec.clone(),
            )?;
            return Ok(None);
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
                },
                images,
            )?;
            match pull.state {
                PullState::Queued => return Ok(Some(RunStage::Queued)),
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
    if crate::fault::run_blocked(root, "run_prepared", intent.request_id)? {
        return Ok(Some(RunStage::Preparing));
    }
    let _guard = ArtifactCache::open(root).try_lock()?;
    let mut spec =
        image::resolve_run(&intent.run, &image.id, &image.defaults).map_err(io::Error::other)?;
    spec.mounts = intent.mounts.clone();
    spec.workspaces = intent.workspaces.clone();
    if intent.worker.is_some() {
        worker.validate_image(&spec)?;
    } else {
        worker.validate(&spec)?;
    }
    store.create_run_on(
        intent.request_id,
        NamedCreation {
            run: intent.run.clone(),
            manifest: image.manifest,
        },
        spec,
        intent.worker,
    )?;
    Ok(None)
}

/// A ready child is still owned by a waiting parent, even after its mutable name
/// has moved. Snapshot identities protect completion after collection captures roots.
pub(crate) fn cache_roots(
    root: &Path,
    intents: &[RunIntent],
    images: &ImageJobs,
    roots: &mut Roots,
) -> io::Result<()> {
    let connection = if intents.iter().any(|intent| {
        intent.prepared.is_none() && matches!(intent.source, RunSource::Registry { .. })
    }) {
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
        let preparation = if let Some(prepared) = intent.prepared {
            Some(prepared)
        } else {
            match &intent.source {
                RunSource::Template { spec, .. } => {
                    roots.images.insert(spec.image.clone());
                    None
                }
                RunSource::Preparation { preparation } => Some(*preparation),
                RunSource::Registry { pull_request, .. } => {
                    let connection = connection
                        .as_ref()
                        .ok_or_else(|| io::Error::other("registry state connection is missing"))?;
                    match crate::pull::get(connection, *pull_request) {
                        Ok(pull) => pull.preparation,
                        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                        Err(error) => return Err(error),
                    }
                }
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
mod tests {
    use super::*;
    use crate::{
        admission::Reservations,
        domain::{InstanceSpec, ObservedState, OperationKind},
        supervisor::RuntimeMode,
        template::{CreateRequest, Manifest, State},
        worker::DriverPaths,
    };

    #[test]
    fn test_template_capacity_wait_survives_restart_without_allocating_attempts()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("node");
        let paths = DriverPaths {
            cell: "/unused/cell".into(),
            firecracker: "/unused/firecracker".into(),
            jailer: "/unused/jailer".into(),
        };
        let mut worker = Worker::open(
            root.as_path().to_owned(),
            RuntimeMode::DiagnosticUnjailed,
            paths.clone(),
        )?;
        let images = ImageJobs::open(
            root.as_path().to_owned(),
            None,
            RuntimeMode::DiagnosticUnjailed,
            paths,
            Default::default(),
        )?;
        let mut pulls = PullJobs::open(root.as_path(), Default::default())?;
        let path = root.as_path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let mut spec: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":"source", "image":"a".repeat(64), "argv":["/bin/sh"], "env":{},
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        let source = store.create(RequestId::new(), spec.clone())?.instance;
        store.request(source.id, RequestId::new(), OperationKind::Stop)?;
        store.observe(
            source.id,
            source.attempt,
            ObservedState::Stopped { outcome: None },
        )?;
        let captured = store.create_template(
            &CreateRequest {
                request_id: RequestId::new(),
                instance: "source".into(),
                name: Some("python".into()),
            },
            128 * 1024 * 1024,
        )?;
        let mut ready = captured.clone();
        ready.state = State::Ready;
        let artifact = crate::checkpoint::Artifact {
            size_bytes: 1,
            sha256: "b".repeat(64),
        };
        ready.manifest = Some(Manifest {
            version: crate::template::VERSION,
            id: captured.id,
            image: spec.image.clone(),
            private_disk: artifact.clone(),
            kernel: artifact.clone(),
            runtime: artifact.clone(),
            application: artifact,
        });
        store.observe_template(&captured, &ready)?;
        let request = RequestId::new();
        let run: RunSpec = serde_json::from_value(serde_json::json!({
            "name":"clone", "image":"", "template":"python",
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        spec.name = "clone".into();
        store.begin_run(
            request,
            run.clone(),
            RunSource::Template {
                template: captured.id,
                manifest: cell_image::ContentDigest::read(b"manifest".as_slice())?,
                spec: Box::new(spec),
            },
        )?;
        // Charge all host RAM to another accepted owner. No large VM is started.
        worker.reserve_auxiliary(Some(Reservations {
            memory_mib: crate::admission::host_memory()?.0,
            disk_bytes: 0,
        }));
        poll(root.as_path(), &worker, &mut store, &images, &mut pulls)?;
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        poll(root.as_path(), &worker, &mut store, &images, &mut pulls)?;
        let intent = store.run_intent(request)?.ok_or("missing pending clone")?;
        assert!(matches!(
            intent.state,
            RunState::Pending {
                stage: RunStage::Capacity
            }
        ));
        assert!(
            matches!(intent.source, RunSource::Template { template, .. } if template == captured.id)
        );
        assert!(store.creation(request)?.is_none());
        assert_eq!(store.list()?.len(), 1);
        assert_eq!(
            std::fs::read_dir(root.as_path().join("attempts"))?.count(),
            0
        );
        let mut conflicting = run;
        conflicting.name = "other".into();
        assert!(matches!(
            start(
                root.as_path(),
                &worker,
                &mut store,
                &images,
                request,
                conflicting,
                None
            ),
            Err(RunError::Store(StoreError::Conflict(_)))
        ));
        Ok(())
    }
}
