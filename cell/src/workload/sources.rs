use std::{collections::BTreeMap, path::Path};

use cell_model::{
    Category, Name, NamedCreation, RequestId, RevisionId, Source, Valid, VolumeMountRequest,
    api::Creation,
    run::{RunSource, RunStage},
    workload::{Acquisition, AcquisitionState, Lifecycle, Placement, Revision, Spec},
};
use cell_protocol::reason;

use super::infrastructure;
use crate::{
    acquisition::{self, Progress, Selection},
    cluster,
    controller::Context,
    error::{Error, Result},
    fault, image,
    preparation::{self, PreparedRecord},
    pull,
    storage::{ArtifactCache, Roots},
    store::{ControllerStore, NewInstance, PullJournal},
    template::files,
    worker::{Worker, admission::Footprint},
};

pub(crate) fn select_template(
    root: &Path,
    worker: &Worker,
    store: &ControllerStore,
    definition: &Valid<Spec>,
) -> Result<Option<RunSource>> {
    let Source::Template(target) = &definition.template.launch.source else {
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

pub(crate) fn poll(context: &mut Context<'_>) -> Result<()> {
    let root = context.root;
    let store = &mut *context.store;
    let images = &*context.images;
    let pulls = &mut *context.pulls;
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
    images: &preparation::Controller,
    pulls: &mut pull::Controller,
    revision: &Revision,
    source: &Acquisition,
) -> Result<()> {
    let selected = match &source.state {
        AcquisitionState::Queued => return select(root, store, images, revision, source),
        AcquisitionState::Acquiring { source, .. } => source,
        _ => return Ok(()),
    };
    let runtime = revision.spec.launch.runtime;
    let stage = match acquisition::preparation(images, pulls, selected, runtime)? {
        Progress::Ready(preparation) => {
            let _guard = ArtifactCache::open(root).try_lock()?;
            match acquisition::prepared(images.get(preparation)?)? {
                Progress::Ready(image) => return pin(store, revision, source, *image),
                Progress::Waiting(stage) => stage,
            }
        }
        Progress::Waiting(stage) => stage,
    };
    store.observe_revision_source(
        source,
        AcquisitionState::Acquiring {
            source: selected.clone(),
            stage,
        },
    )?;
    Ok(())
}

// Picks where a queued revision's image comes from: the local cache, a running
// preparation, or a registry pull.
fn select(
    root: &Path,
    store: &mut ControllerStore,
    images: &preparation::Controller,
    revision: &Revision,
    source: &Acquisition,
) -> Result<()> {
    let _guard = ArtifactCache::open(root).try_lock()?;
    let Source::Image(image) = &revision.spec.launch.source else {
        return Err(Error::internal(
            "template workload was accepted without its pinned source",
        ));
    };
    let launch = &revision.spec.launch;
    let selection = match acquisition::select(
        images,
        image,
        launch.runtime,
        launch.pull_policy,
        source.request_id,
    )? {
        Selection::Ready { image, .. } => return pin(store, revision, source, *image),
        Selection::Pending(selection) => selection,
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
    run.name = Name::workload_run(request.as_uuid());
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
        Placement::Local => {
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
        Placement::Cluster { labels } => {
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
    images: &preparation::Controller,
    roots: &mut Roots,
) -> Result<()> {
    let journal = PullJournal::open_existing(root)?;
    for source in store.list_revision_sources()? {
        if let AcquisitionState::Acquiring { source, .. } = source.state {
            acquisition::protect(journal.as_ref(), images, &source, roots)?;
        }
    }
    Ok(())
}
