use std::{collections::BTreeMap, path::Path};

use capsid_artifact::ArtifactCache;
use capsid_controller::{Context, Destination};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    Category, Name, NamedCreation, RequestId, RevisionId, Source, Valid, VolumeMountRequest,
    api::Creation,
    image::PreparedRecord,
    run::{RunSource, RunStage},
    workload::{Acquisition, AcquisitionState, Lifecycle, Placement, Revision, Spec},
};
use capsid_preparation::acquisition::{self, Progress, Selection};
use capsid_protocol::reason;
use capsid_store::{ControllerStore, NewInstance};
use capsid_template::files;

pub fn select_template(
    context: &Context<'_>,
    definition: &Valid<Spec>,
) -> Result<Option<RunSource>> {
    let source = template_source(context.store, context.root, definition)?;
    if let Some(RunSource::Template { spec, .. }) = &source {
        context.worker.validate(spec)?;
    }
    Ok(source)
}

// Without the worker's checks, which a child gets from the worker it lands on.
pub fn template_source(
    store: &ControllerStore,
    root: &Path,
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
    for source in context.store.list_revision_sources()? {
        if !matches!(
            source.state,
            AcquisitionState::Queued | AcquisitionState::Acquiring { .. }
        ) {
            continue;
        }

        let revision = context.store.find_workload_revision(source.revision)?;
        if context.store.find_workload(revision.workload)?.state != Lifecycle::Active {
            continue;
        }

        if !context.store.group_launch_admitted(revision.workload)? {
            continue;
        }
        match advance(context, &revision, &source) {
            Ok(()) => {}
            Err(error) if error.is_infrastructure() => return Err(error),
            Err(error) if error.category() == Category::Busy => {}
            Err(error) => context.store.observe_revision_source(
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
    let mut resolved = revision
        .spec
        .run(revision.id)
        .resolve(&image.id, &image.defaults)?;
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

fn advance(context: &mut Context<'_>, revision: &Revision, source: &Acquisition) -> Result<()> {
    let selected = match &source.state {
        AcquisitionState::Queued => return select(context, revision, source),
        AcquisitionState::Acquiring { source, .. } => source,
        _ => return Ok(()),
    };
    let runtime = revision.spec.launch.runtime;
    let project = context.store.find_workload(revision.workload)?.project;
    let stage = match acquisition::preparation(
        context.images,
        context.pulls,
        project,
        selected,
        runtime,
    )? {
        Progress::Ready(preparation) => {
            let _guard = ArtifactCache::open(context.root).try_lock()?;
            match acquisition::prepared(context.images.find(preparation)?)? {
                Progress::Ready(image) => return pin(context.store, revision, source, *image),
                Progress::Waiting(stage) => stage,
            }
        }
        Progress::Waiting(stage) => stage,
    };
    context.store.observe_revision_source(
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
fn select(context: &mut Context<'_>, revision: &Revision, source: &Acquisition) -> Result<()> {
    let _guard = ArtifactCache::open(context.root).try_lock()?;
    let Source::Image(image) = &revision.spec.launch.source else {
        return Err(Error::internal(
            "template workload was accepted without its pinned source",
        ));
    };
    let launch = &revision.spec.launch;
    let project = context.store.find_workload(revision.workload)?.project;
    let lineage = context.store.lineage(project)?;
    let selection = match acquisition::select(
        context.images,
        &lineage,
        image,
        launch.runtime,
        launch.pull_policy,
        source.request_id,
    )? {
        Selection::Ready { image, .. } => return pin(context.store, revision, source, *image),
        Selection::Pending(selection) => selection,
    };
    context.store.observe_revision_source(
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
    identity: &BTreeMap<String, String>,
) -> Result<Option<Creation>> {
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
    if let Some(creation) = context.store.replay_create_run(request, &run)? {
        return Ok(Some(creation));
    }

    let source = context.store.request_revision_source(revision.id)?;
    let AcquisitionState::Ready {
        manifest, resolved, ..
    } = source.state
    else {
        return match source.state {
            AcquisitionState::Failed { reason } => Err(Error::internal(reason)),
            _ => Ok(None),
        };
    };
    if fault::run_blocked(context.root, "run_prepared", request)? {
        return Ok(None);
    }

    let _guard = ArtifactCache::open(context.root).try_lock()?;
    let mut spec = *resolved;
    spec.name.clone_from(&run.name);
    spec.environment.extend(identity.clone());
    let destination = match &revision.spec.placement {
        Placement::Local => {
            fault::service_capacity(context.root, request)?;
            Destination::Local
        }
        Placement::Cluster { labels } => Destination::Scheduled(labels),
    };
    let instance = NewInstance::new(request, spec).run(NamedCreation { run, manifest });
    Ok(Some(context.create_instance(instance, destination)?))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use capsid_controller::testing;
    use capsid_host::StateLayout;
    use capsid_model::{Category, RequestId, Valid, time::UnixMillis, workload::Kind};
    use capsid_placement::reservation::Reservations;
    use capsid_store::testing::{
        Result, image_id,
        templates::{capture, job_source, ready},
    };

    use super::launch;

    #[test]
    fn test_template_jobs_and_services_wait_for_capacity_without_allocating_attempts() -> Result {
        for kind in [Kind::Job, Kind::Service] {
            capacity_wait(kind)?;
        }
        Ok(())
    }

    fn capacity_wait(kind: Kind) -> Result {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("node");
        let mut core = testing::core(&root)?;
        let store = &mut core.store;
        let (_, record) = capture(store)?;
        let record = ready(store, &record)?;
        let (mut definition, selection) = job_source(store, &record, "waiting")?;
        definition.template.kind = kind;
        let job = store.deploy_workload_with_source(
            RequestId::new(),
            Valid::create(definition)?,
            Some(selection),
            None,
            UnixMillis::now(),
        )?;
        fs::create_dir_all(root.image(&record.image))?;
        fs::write(
            root.image(&record.image).manifest(),
            capsid_artifact::testing::manifest("unopened.ext4", &image_id('0'), 1, "/bin/true")?,
        )?;
        core.worker.reserve_auxiliary(Some(Reservations {
            memory_mib: capsid_host::host_memory()?.total_mib,
            disk_bytes: 0,
        }));
        let run_request = job.replicas.first().ok_or("missing replica")?.run_request;
        for _ in 0..2 {
            let revision = core.store.find_workload_revision(job.revision)?;
            match launch(
                &mut core.context()?,
                &revision,
                run_request,
                &Default::default(),
            ) {
                Err(error) if error.category() == Category::Busy => {}
                Err(error) => return Err(error.into()),
                Ok(_) => return Err("capacity wait unexpectedly accepted a launch".into()),
            }
            testing::reopen_store(&mut core)?;
        }
        let store = &core.store;
        assert!(store.get_creation(run_request)?.is_none());
        if let Some(run) = job.job {
            assert_eq!(store.find_job_run(job.id, run)?.attempts, 0);
        }
        assert_eq!(fs::read_dir(root.attempts())?.count(), 0);
        assert_eq!(
            store.inspect_template("python")?.workload_consumers,
            vec![job.id]
        );
        Ok(())
    }
}
