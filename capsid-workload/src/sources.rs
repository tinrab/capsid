use std::{collections::BTreeMap, path::Path};

use capsid_artifact::{ArtifactCache, image};
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    Category, Name, NamedCreation, RequestId, RevisionId, Source, Valid, VolumeMountRequest,
    api::Creation,
    run::{RunSource, RunStage},
    workload::{Acquisition, AcquisitionState, Lifecycle, Placement, Revision, Spec},
};
use capsid_placement::reservation::Footprint;
use capsid_preparation::{
    self as preparation, PreparedRecord,
    acquisition::{self, Progress, Selection},
    pull,
};
use capsid_protocol::reason;
use capsid_store::{ControllerStore, NewInstance};
use capsid_template::files;
use capsid_worker::Worker;

use super::infrastructure;

pub fn select_template(
    root: &Path,
    worker: &Worker,
    store: &ControllerStore,
    definition: &Valid<Spec>,
) -> Result<Option<RunSource>> {
    let source = template_source(root, store, definition)?;
    if let Some(RunSource::Template { spec, .. }) = &source {
        worker.validate(spec)?;
    }
    Ok(source)
}

// Without the worker's checks, which a child gets from the worker it lands on.
pub fn template_source(
    root: &Path,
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
    Ok(Some(RunSource::Template {
        template: record.id,
        manifest,
        spec: Box::new(spec),
    }))
}

pub fn poll(context: &mut Context<'_>) -> Result<()> {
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
    let project = store.find_workload(revision.workload)?.project;
    let stage = match acquisition::preparation(images, pulls, project, selected, runtime)? {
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
    let project = store.find_workload(revision.workload)?.project;
    let selection = match acquisition::select(
        images,
        project,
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

pub fn launch(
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
            let candidates =
                capsid_cluster_registry::placement::placement_candidates(store, root, labels)?;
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

#[cfg(test)]
mod tests {
    use capsid_host::StateLayout;
    use capsid_model::{RequestId, Valid};
    use capsid_store::{
        ControllerStore,
        testing::{
            Result, image_id,
            templates::{capture, job_source, ready},
        },
    };

    use super::launch;

    #[test]
    fn test_template_jobs_and_services_wait_for_capacity_without_allocating_attempts() -> Result {
        for kind in [
            capsid_model::workload::Kind::Job,
            capsid_model::workload::Kind::Service,
        ] {
            capacity_wait(kind)?;
        }
        Ok(())
    }

    fn capacity_wait(kind: capsid_model::workload::Kind) -> Result {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("node");
        let path = root.controller_db();
        let mut core = capsid_controller::testing::core(&root)?;
        let store = &mut core.store;
        let (_, record) = capture(store)?;
        let record = ready(store, &record)?;
        let (mut definition, selection) = job_source(store, &record, "waiting")?;
        definition.template.kind = kind;
        let job = store.deploy_workload_with_source(
            RequestId::new(),
            Valid::create(definition)?,
            Some(selection),
        )?;
        std::fs::create_dir_all(root.image(&record.image))?;
        std::fs::write(
            root.image(&record.image).manifest(),
            capsid_artifact::image::test_manifest("unopened.ext4", &image_id('0'), 1, "/bin/true"),
        )?;
        core.worker.admission_mut().auxiliary = Some(capsid_placement::reservation::Reservations {
            memory_mib: capsid_host::host_memory()?.total_mib,
            disk_bytes: 0,
        });
        let run_request = job.replicas.first().ok_or("missing replica")?.run_request;
        for _ in 0..2 {
            let revision = core.store.find_workload_revision(job.revision)?;
            match launch(
                &mut core.context()?,
                &revision,
                run_request,
                false,
                &Default::default(),
            ) {
                Err(error) if error.category() == capsid_model::Category::Busy => {}
                Err(error) => return Err(error.into()),
                Ok(_) => return Err("capacity wait unexpectedly accepted a launch".into()),
            }
            drop(core.store);
            core.store = ControllerStore::open(&capsid_authority::Authority::isolated(&path)?)?;
        }
        let store = &core.store;
        assert!(store.get_creation(run_request)?.is_none());
        if let Some(run) = job.job {
            assert_eq!(store.find_job_run(&job.id.to_string(), run)?.attempts, 0);
        }
        assert_eq!(std::fs::read_dir(root.attempts())?.count(), 0);
        assert_eq!(
            store.inspect_template("python")?.workload_consumers,
            vec![job.id]
        );
        Ok(())
    }
}
