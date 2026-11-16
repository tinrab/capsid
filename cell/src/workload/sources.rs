use std::{collections::BTreeMap, io, path::Path};

use super::{Acquisition, AcquisitionState, Lifecycle, Revision, infrastructure};
use crate::{
    cluster,
    controller::Context,
    domain::{NamedCreation, PreparationId, PullPolicy, RequestId, RevisionId, VolumeMountRequest},
    error::{Category, Error, Result},
    fault,
    host::IgnoreNotFound,
    image,
    preparation::{Availability, Images, PreparationState, PreparedRecord},
    pruning::Roots,
    pull::{self, PullOperation, PullRequest, PullState},
    reason,
    runs::{RunSource, RunStage},
    storage::ArtifactCache,
    store::{ControllerStore, Creation, NewInstance},
    template::files,
    worker::{Worker, admission::Footprint},
};

pub(crate) fn select_template(
    root: &Path,
    worker: &Worker,
    store: &ControllerStore,
    definition: &super::Spec,
) -> Result<Option<RunSource>> {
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
    context: &mut Context<'_>,
    images: &Images,
    pulls: &mut pull::Controller,
) -> Result<()> {
    let root = context.root;
    let store = &mut *context.store;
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
            Err(error) if infrastructure(&error) => return Err(error),
            Err(error) if error.category() == Category::Busy => {}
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
) -> Result<()> {
    let mut resolved =
        image::resolve_run(&revision.spec.run(revision.id), &image.id, &image.defaults)?;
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
    images: &Images,
    pulls: &mut pull::Controller,
    revision: &Revision,
    source: &Acquisition,
) -> Result<()> {
    let selected = match &source.state {
        AcquisitionState::Queued => return select(root, store, images, revision, source),
        AcquisitionState::Acquiring { source, .. } => source,
        _ => return Ok(()),
    };
    let preparation = match selected {
        RunSource::Template { .. } => {
            return Err(Error::internal(
                "template workload is missing its acceptance-time source pin",
            ));
        }
        RunSource::Preparation { preparation } => *preparation,
        RunSource::Registry {
            reference,
            pull_request,
        } => {
            let request = PullRequest {
                request_id: *pull_request,
                reference: reference.clone(),
                runtime: revision.spec.launch.runtime,
            };
            let pull = pulls.start(request, images)?;
            let Some(preparation) = pulled(&pull)? else {
                let stage = pull_stage(&pull.state).unwrap_or(RunStage::Preparing);
                let acquiring = AcquisitionState::Acquiring {
                    source: selected.clone(),
                    stage,
                };
                store.observe_revision_source(source, acquiring)?;
                return Ok(());
            };
            preparation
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
        PreparationState::Failed { reason, category } => Err(Error::internal(
            category.diagnostic("image preparation", &reason),
        )),
        PreparationState::Unknown { reason } => Err(Error::internal(format!(
            "image preparation is unavailable: {reason}"
        ))),
        PreparationState::Ready { .. } => {
            Err(Error::conflict("pinned revision preparation was evicted"))
        }
    }
}

fn pull_stage(state: &PullState) -> Option<RunStage> {
    match state {
        PullState::Queued { .. } => Some(RunStage::Queued),
        PullState::Resolving => Some(RunStage::Resolving),
        PullState::Transferring => Some(RunStage::Transferring),
        PullState::Preparing => Some(RunStage::Preparing),
        PullState::Ready | PullState::Failed { .. } => None,
    }
}

// Returns the preparation of a completed pull, or None while it runs.
fn pulled(pull: &PullOperation) -> Result<Option<PreparationId>> {
    match &pull.state {
        PullState::Ready => pull
            .preparation
            .map(Some)
            .ok_or_else(|| Error::internal("completed revision pull has no preparation identity")),
        PullState::Failed { reason, category } => Err(Error::internal(
            category.diagnostic("image acquisition", reason),
        )),
        _ => Ok(None),
    }
}

// Picks where a queued revision's image comes from: the local cache, a running
// preparation, or a registry pull.
fn select(
    root: &Path,
    store: &mut ControllerStore,
    images: &Images,
    revision: &Revision,
    source: &Acquisition,
) -> Result<()> {
    let _guard = ArtifactCache::open(root).try_lock()?;
    let super::Source::Image(image) = &revision.spec.launch.source else {
        return Err(Error::internal(
            "template workload was accepted without its pinned source",
        ));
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
                return Err(Error::internal(
                    category.diagnostic("image preparation", &reason),
                ));
            }
            PreparationState::Unknown { reason } => {
                return Err(Error::internal(format!(
                    "selected image preparation is unavailable: {reason}"
                )));
            }
            PreparationState::Ready { .. } => {
                return Err(Error::conflict(
                    "selected image cache was evicted; use a fresh pull or import request",
                ));
            }
        },
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if revision.spec.launch.pull_policy == PullPolicy::Never {
                return Err(Error::conflict(
                    "image is not cached and pull policy is never; use cell pull or --pull missing",
                ));
            }

            images.require_assets()?;
            RunSource::Registry {
                reference: image.parse()?,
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
    Ok(())
}

pub(crate) fn launch(
    context: &mut Context<'_>,
    revision: &Revision,
    request: RequestId,
    replacement: bool,
    identity: &BTreeMap<String, String>,
) -> Result<Option<Creation>> {
    let Context {
        root,
        store,
        worker,
        ..
    } = context;
    let root = *root;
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
            AcquisitionState::Failed { reason } => Err(Error::internal(reason)),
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
    images: &Images,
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
                pull::get(&connection, pull_request)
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
