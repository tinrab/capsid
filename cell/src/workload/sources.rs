use std::{collections::BTreeMap, io, path::Path};

use super::{Acquisition, AcquisitionState, Lifecycle, Revision};
use crate::{
    admission::Footprint,
    cluster,
    domain::{NamedCreation, PullPolicy, RequestId, RevisionId, VolumeMountRequest},
    error::Error,
    fault,
    host::IgnoreNotFound,
    image,
    preparation::{Availability, ImageJobs, PreparationState, PreparedRecord},
    pruning::Roots,
    pull::{PullJobs, PullRequest, PullState},
    reason,
    runs::{RunSource, RunStage},
    storage::ArtifactCache,
    store::{ControllerStore, Creation, NewInstance, StoreError},
    template::files,
    worker::Worker,
};

pub(crate) fn select_template(
    root: &Path,
    worker: &Worker,
    store: &ControllerStore,
    definition: &super::Spec,
) -> Result<Option<RunSource>, Error> {
    definition.validate()?;
    let super::Source::Template(target) = &definition.template.launch.source else {
        return Ok(None);
    };
    let _cache = ArtifactCache::open(root).try_lock()?;
    let record = store.find_template(target)?;
    let run = definition.template.run(RevisionId::new());
    let (manifest, mut spec) = files::select(root, &record, &run)?;
    spec.mounts = store.resolve_mounts(&run.launch.mounts)?;
    spec.workspaces = store.resolve_workspaces(&run.launch.workspaces)?;
    worker.validate(&spec)?;
    Ok(Some(RunSource::Template {
        template: record.id,
        manifest,
        spec: Box::new(spec),
    }))
}

pub(crate) fn poll(
    root: &Path,
    store: &mut ControllerStore,
    images: &ImageJobs,
    pulls: &mut PullJobs,
) -> Result<(), Error> {
    for source in store.list_revision_sources()? {
        if !matches!(
            source.state,
            AcquisitionState::Queued | AcquisitionState::Acquiring { .. }
        ) {
            continue;
        }

        let revision = store.find_workload_revision(source.revision)?;
        if store.find_workload(revision.workload)?.state != Lifecycle::Active {
            continue;
        }

        if !store.group_launch_admitted(revision.workload)? {
            continue;
        }
        match advance(root, store, images, pulls, &revision, &source) {
            Ok(()) => {}
            Err(Error::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(
                error @ Error::Store(
                    StoreError::Sqlite(_)
                    | StoreError::Json(_)
                    | StoreError::Io(_)
                    | StoreError::Authority(_),
                ),
            ) => {
                return Err(error);
            }
            Err(error) => store.observe_revision_source(
                &source,
                AcquisitionState::Failed {
                    reason: reason::of(&error),
                },
            )?,
        }
    }
    Ok(())
}

fn pin(
    store: &mut ControllerStore,
    revision: &Revision,
    source: &Acquisition,
    image: PreparedRecord,
) -> Result<(), Error> {
    let mut resolved =
        image::resolve_run(&revision.spec.run(revision.id), &image.id, &image.defaults)
            .map_err(io::Error::other)?;
    resolved.mounts = revision.mounts.clone();
    resolved.workspaces = revision.workspaces.clone();
    store.observe_revision_source(
        source,
        AcquisitionState::Ready {
            template: None,
            manifest: image.manifest,
            resolved: Box::new(resolved),
        },
    )?;
    Ok(())
}

fn advance(
    root: &Path,
    store: &mut ControllerStore,
    images: &ImageJobs,
    pulls: &mut PullJobs,
    revision: &Revision,
    source: &Acquisition,
) -> Result<(), Error> {
    let selected = match &source.state {
        AcquisitionState::Queued => {
            let _guard = ArtifactCache::open(root).try_lock()?;
            let super::Source::Image(image) = &revision.spec.launch.source else {
                return Err(io::Error::other(
                    "template workload was accepted without its pinned source",
                )
                .into());
            };
            let selection = match images.lookup(image, Some(revision.spec.launch.runtime)) {
                Ok(entry) => match entry.preparation.state {
                    PreparationState::Ready { image, .. }
                        if entry.preparation.availability == Availability::Available =>
                    {
                        return pin(store, revision, source, *image);
                    }
                    PreparationState::Queued | PreparationState::Preparing { .. } => {
                        RunSource::Preparation {
                            preparation: entry.preparation.id,
                        }
                    }
                    PreparationState::Failed { reason, category } => {
                        return Err(io::Error::other(
                            category.diagnostic("image preparation", &reason),
                        )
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
                    if revision.spec.launch.pull_policy == PullPolicy::Never {
                        return Err(io::Error::other("image is not cached and pull policy is never; use cell pull or --pull missing").into());
                    }

                    images.require_assets()?;
                    RunSource::Registry {
                        reference: image.parse().map_err(io::Error::other)?,
                        pull_request: source.request_id,
                    }
                }
                Err(error) => return Err(error.into()),
            };
            store.observe_revision_source(
                source,
                AcquisitionState::Acquiring {
                    source: selection,
                    stage: RunStage::Queued,
                },
            )?;
            return Ok(());
        }
        AcquisitionState::Acquiring { source, .. } => source,
        _ => return Ok(()),
    };
    let preparation = match selected {
        RunSource::Template { .. } => {
            return Err(io::Error::other(
                "template workload is missing its acceptance-time source pin",
            )
            .into());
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
                    runtime: revision.spec.launch.runtime,
                },
                images,
            )?;
            let stage = match pull.state {
                PullState::Queued { .. } => Some(RunStage::Queued),
                PullState::Resolving => Some(RunStage::Resolving),
                PullState::Transferring => Some(RunStage::Transferring),
                PullState::Preparing => Some(RunStage::Preparing),
                PullState::Ready => None,
                PullState::Failed { reason, category } => {
                    return Err(io::Error::other(
                        category.diagnostic("image acquisition", &reason),
                    )
                    .into());
                }
            };
            if let Some(stage) = stage {
                store.observe_revision_source(
                    source,
                    AcquisitionState::Acquiring {
                        source: selected.clone(),
                        stage,
                    },
                )?;
                return Ok(());
            }
            pull.preparation.ok_or_else(|| {
                io::Error::other("completed revision pull has no preparation identity")
            })?
        }
    };
    let _guard = ArtifactCache::open(root).try_lock()?;
    let prepared = images.get(preparation)?;
    match prepared.state {
        PreparationState::Ready { image, .. }
            if prepared.availability == Availability::Available =>
        {
            pin(store, revision, source, *image)
        }
        PreparationState::Queued | PreparationState::Preparing { .. } => {
            store.observe_revision_source(
                source,
                AcquisitionState::Acquiring {
                    source: selected.clone(),
                    stage: RunStage::Preparing,
                },
            )?;
            Ok(())
        }
        PreparationState::Failed { reason, category } => {
            Err(io::Error::other(category.diagnostic("image preparation", &reason)).into())
        }
        PreparationState::Unknown { reason } => {
            Err(io::Error::other(format!("image preparation is unavailable: {reason}")).into())
        }
        PreparationState::Ready { .. } => {
            Err(io::Error::other("pinned revision preparation was evicted").into())
        }
    }
}

pub(crate) fn launch(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    revision: &Revision,
    request: RequestId,
    replacement: bool,
    identity: &BTreeMap<String, String>,
) -> Result<Option<Creation>, Error> {
    let mut run = revision.spec.run(revision.id);
    run.name = format!("wl-{request}");
    run.launch.environment.extend(identity.clone());
    run.launch.mounts = revision
        .mounts
        .iter()
        .map(|mount| VolumeMountRequest {
            volume: mount.volume.to_string(),
            target: mount.target.clone(),
            read_only: mount.read_only,
        })
        .collect();
    if let Some(creation) = store.replay_create_run(request, &run)? {
        return Ok(Some(creation));
    }

    let source = store.request_revision_source(revision.id)?;
    let AcquisitionState::Ready {
        template,
        manifest,
        resolved,
    } = source.state
    else {
        return match source.state {
            AcquisitionState::Failed { reason } => Err(io::Error::other(reason).into()),
            _ => Ok(None),
        };
    };
    if fault::run_blocked(root, "run_prepared", request)? {
        return Ok(None);
    }

    let _guard = ArtifactCache::open(root).try_lock()?;
    let mut spec = *resolved;
    spec.name.clone_from(&run.name);
    spec.environment.extend(identity.clone());
    match &revision.spec.placement {
        super::Placement::Local => {
            worker.validate(&spec)?;
            if replacement || template.is_some() {
                fault::service_capacity(root, request)?;
            }

            worker.admit_replacement(Footprint::from(&spec), &store.list_instances()?)?;
            let creation = store.create_instance(
                NewInstance::new(request, spec).run(NamedCreation { run, manifest }),
            )?;
            worker.reserve_attempt(&creation.instance)?;
            Ok(Some(creation))
        }
        super::Placement::Cluster { labels } => {
            worker.validate_image(&spec)?;
            let candidates = cluster::placement_candidates(root, labels)?;
            Ok(Some(
                store.create_instance(
                    NewInstance::new(request, spec)
                        .run(NamedCreation { run, manifest })
                        .scheduled(&candidates),
                )?,
            ))
        }
    }
}

pub(crate) fn cache_roots(
    root: &Path,
    store: &ControllerStore,
    images: &ImageJobs,
    roots: &mut Roots,
) -> io::Result<()> {
    for source in store.list_revision_sources()? {
        let AcquisitionState::Acquiring { source, .. } = source.state else {
            continue;
        };
        let preparation = match source {
            RunSource::Template { .. } => {
                return Err(io::Error::other(
                    "template workload is missing its acceptance-time source pin",
                ));
            }
            RunSource::Preparation { preparation } => Some(preparation),
            RunSource::Registry { pull_request, .. } => {
                let path = root.join("pulls.db");
                if !path.exists() {
                    continue;
                }

                let connection = rusqlite::Connection::open_with_flags(
                    path,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .map_err(io::Error::other)?;
                crate::pull::get(&connection, pull_request)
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
