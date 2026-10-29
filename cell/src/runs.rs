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

fn local_capacity(
    root: &Path,
    worker: &Worker,
    store: &ControllerStore,
    request: RequestId,
    spec: &crate::domain::InstanceSpec,
) -> Result<bool, RunError> {
    if crate::fault::run_blocked(root, "run_capacity", request)? {
        return Ok(false);
    }
    match worker.admit_replacement(
        &spec.resources,
        spec.egress,
        spec.private_network.is_some(),
        &store.list()?,
    ) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn try_create(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    request: RequestId,
    input: NamedCreation,
    spec: crate::domain::InstanceSpec,
    target: Option<crate::domain::NodeId>,
) -> Result<Option<Creation>, RunError> {
    if let Some(node) = target {
        worker.validate_image(&spec)?;
        let candidates = match crate::cluster::placement_candidates(root, &Default::default()) {
            Ok(candidates) => candidates,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        return match store.create_targeted_run(request, input, spec, node, &candidates) {
            Ok(creation) => Ok(Some(creation)),
            Err(StoreError::Busy(_)) => Ok(None),
            Err(error) => Err(error.into()),
        };
    }
    worker.validate(&spec)?;
    if !local_capacity(root, worker, store, request, &spec)? {
        return Ok(None);
    }
    let creation = store.create_run(request, input, spec)?;
    worker.reserve_attempt(&creation.instance)?;
    Ok(Some(creation))
}

pub(crate) fn start(
    root: &Path,
    worker: &mut Worker,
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
        let (manifest, mut spec) = crate::template::files::select(root, &record, &run)?;
        spec.mounts = mounts;
        spec.workspaces = workspaces;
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
    let source = match images.lookup(&run.image) {
        Ok(entry) => match entry.preparation.state {
            PreparationState::Ready { image, .. }
                if entry.preparation.availability == Availability::Available =>
            {
                let mut spec = image::resolve_run(&run, &image.id, &image.defaults)
                    .map_err(io::Error::other)?;
                spec.mounts = mounts;
                spec.workspaces = workspaces;
                let creation = try_create(
                    root,
                    worker,
                    store,
                    request,
                    NamedCreation {
                        run: run.clone(),
                        manifest: image.manifest,
                    },
                    spec,
                    target,
                )?;
                if let Some(creation) = creation {
                    return Ok(RunResponse::Created(Box::new(creation)));
                }
                store.begin_run_on(
                    request,
                    run,
                    RunSource::Preparation {
                        preparation: entry.preparation.id,
                    },
                    target,
                )?;
                let intent = store.advance_run(
                    request,
                    RunState::Pending {
                        stage: RunStage::Capacity,
                    },
                )?;
                return Ok(RunResponse::Pending(Box::new(intent)));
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
    worker: &mut Worker,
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
    worker: &mut Worker,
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
    use crate::versions;
    use crate::{
        admission::Reservations,
        domain::{InstanceSpec, ObservedState, OperationKind},
        supervisor::RuntimeMode,
        template::{CreateRequest, Manifest, State},
        worker::DriverPaths,
    };

    fn prepared_metadata(root: &Path, image: &str) -> io::Result<()> {
        let directory = root.join("images").join(image);
        std::fs::create_dir_all(&directory)?;
        let artifact =
            serde_json::json!({"path":"unopened.ext4", "sha256":"0".repeat(64), "size_bytes":1});
        std::fs::write(
            directory.join("prepared.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema_version":2, "architecture":"x86_64", "firecracker_version":"1.17.0",
                "guest_protocol_version":cell_protocol::VERSION,
                "kernel":artifact,"runtime":artifact,"application":artifact,
                "argv":["/app"],"env":{},"process":cell_protocol::ProcessSettings::default()
            }))?,
        )?;
        Ok(())
    }

    #[test]
    fn test_image_runs_wait_before_creation_keep_their_source_and_allow_cancellation()
    -> Result<(), Box<dyn std::error::Error>> {
        for (cached, target) in [
            (true, None),
            (false, None),
            (true, Some(crate::domain::NodeId::new())),
            (false, Some(crate::domain::NodeId::new())),
        ] {
            let temporary = tempfile::tempdir()?;
            let state = temporary.path().join("node");
            let root = state.as_path();
            let paths = DriverPaths {
                cell: "/unused/cell".into(),
                firecracker: "/unused/firecracker".into(),
                jailer: "/unused/jailer".into(),
            };
            let mut worker = Worker::open(
                root.to_owned(),
                RuntimeMode::DiagnosticUnjailed,
                paths.clone(),
            )?;
            let images = ImageJobs::open(
                root.to_owned(),
                None,
                RuntimeMode::DiagnosticUnjailed,
                paths,
                Default::default(),
            )?;
            let mut pulls = PullJobs::open(root, Default::default())?;
            let mut store = ControllerStore::open(&root.join("controller.db"))?;
            ArtifactCache::configure(root, None)?;
            let image = "a".repeat(64);
            prepared_metadata(root, &image)?;
            let id = crate::domain::PreparationId::new();
            let prepared = serde_json::json!({
                "kind":"ready", "cache_hit":false,
                "image":{"id":image,"manifest":format!("sha256:{}", "b".repeat(64)),"assets":"fixture",
                    "defaults":{"entrypoint":["/app"],"command":[],"environment":{},"working_directory":"/","user":"0:0","stop_signal":"SIGTERM"}}
            });
            let mut preparation = serde_json::json!({
                "id":id,"attempt":crate::domain::AttemptId::new(),
                "request":{"request_id":RequestId::new(),"archive":format!("sha256:{}", "c".repeat(64)),"name":"cached","reference":null},
                "state":if cached { prepared.clone() } else { serde_json::json!({"kind":"queued"}) },
                "cleanup":"resources_removed"
            });
            let catalog = rusqlite::Connection::open(root.join("images.db"))?;
            catalog.execute(
                "INSERT INTO preparations(id,cache_key,record) VALUES(?1,'fixture',?2)",
                rusqlite::params![id.to_string(), serde_json::to_string(&preparation)?],
            )?;
            catalog.execute(
                "INSERT INTO image_names(name,preparation) VALUES('cached',?1)",
                [id.to_string()],
            )?;
            worker.reserve_auxiliary(Some(Reservations {
                memory_mib: crate::admission::host_memory()?.0,
                disk_bytes: 0,
            }));
            let request = RequestId::new();
            let run: RunSpec = serde_json::from_value(serde_json::json!({
                "name":"waiting","image":"cached","resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
            }))?;
            assert!(matches!(
                start(
                    root,
                    &mut worker,
                    &mut store,
                    &images,
                    request,
                    run.clone(),
                    target
                )?,
                RunResponse::Pending(_)
            ));
            preparation["state"] = prepared;
            catalog.execute(
                "UPDATE preparations SET record=?1 WHERE id=?2",
                rusqlite::params![serde_json::to_string(&preparation)?, id.to_string()],
            )?;
            poll(root, &mut worker, &mut store, &images, &mut pulls)?;
            let retained = store
                .run_intent(request)?
                .ok_or("missing waiting image run")?;
            assert_eq!(
                retained.state,
                RunState::Pending {
                    stage: RunStage::Capacity
                }
            );
            assert_eq!(retained.source, RunSource::Preparation { preparation: id });
            assert!(store.list()?.is_empty());
            let cancelled = RequestId::new();
            let mut other = run.clone();
            other.name = "cancelled".into();
            start(
                root,
                &mut worker,
                &mut store,
                &images,
                cancelled,
                other,
                target,
            )?;
            cancel(&mut store, cancelled)?;
            catalog.execute("DELETE FROM image_names", [])?;
            drop(store);
            let mut store = ControllerStore::open(&root.join("controller.db"))?;
            assert!(matches!(
                start(root, &mut worker, &mut store, &images, request, run, target)?,
                RunResponse::Pending(_)
            ));
            worker.reserve_auxiliary(Some(Reservations::default()));
            poll(root, &mut worker, &mut store, &images, &mut pulls)?;
            if target.is_some() {
                assert!(
                    store.creation(request)?.is_none(),
                    "offline target fell back to local execution"
                );
                let retained = store.run_intent(request)?.ok_or("lost selected worker")?;
                assert_eq!(retained.worker, target);
                assert_eq!(retained.source, RunSource::Preparation { preparation: id });
                assert!(store.creation(cancelled)?.is_none());
                cancel(&mut store, request)?;
                poll(root, &mut worker, &mut store, &images, &mut pulls)?;
                assert!(store.list()?.is_empty());
                continue;
            }
            let created = store
                .creation(request)?
                .ok_or("capacity release did not create original run")?;
            assert_eq!(created.instance.spec.image, image);
            assert_eq!(store.list()?.len(), 1);
            assert!(store.creation(cancelled)?.is_none());
            assert_eq!(
                store
                    .run_intent(cancelled)?
                    .ok_or("lost cancellation")?
                    .state,
                RunState::Cancelled
            );
            assert_eq!(
                worker.reservations(&store.list()?, None)?.memory_mib,
                created.instance.spec.reserved_memory_mib()?
            );
            assert_eq!(std::fs::read_dir(root.join("attempts"))?.count(), 0);
        }
        Ok(())
    }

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
        prepared_metadata(root.as_path(), &spec.image)?;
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
            version: versions::STATE,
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
        poll(root.as_path(), &mut worker, &mut store, &images, &mut pulls)?;
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        poll(root.as_path(), &mut worker, &mut store, &images, &mut pulls)?;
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
                &mut worker,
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
