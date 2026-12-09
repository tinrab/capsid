use capsid_artifact::ArtifactCache;
use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::{Context, Destination};
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    InstanceSpec, Name, NamedCreation, RequestId, VolumeMountRequest,
    api::Creation,
    image::PreparedRecord,
    run::RunStage,
    volume::Volume,
    workload::{Acquisition, AcquisitionState, Lifecycle, Placement, Replica, Revision, Workload},
};
use capsid_preparation::acquisition::{self, Progress, Selection};
use capsid_protocol::{ContentDigest, reason};
use capsid_store::{ClaimVolumes, ControllerStore, NewInstance};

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
    let launch = &revision.spec.launch;
    let project = context.store.find_workload(revision.workload)?.project;
    let lineage = context.store.lineage(project)?;
    let selection = match acquisition::select(
        context.images,
        &lineage,
        &launch.image,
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

// What a replica's launch came to.
#[derive(Debug)]
pub enum Launched {
    Created(Box<Creation>),

    // The image, or the replica's volumes, are not ready yet.
    Waiting(Option<String>),
}

// Launches `replica` of `workload` from `revision` under `request`: its first
// launch, or a rollout's candidate. A stateful replica mounts the volumes of
// its claims, which its first start makes on the worker it is placed on.
pub fn launch(
    context: &mut Context<'_>,
    workload: &Workload,
    revision: &Revision,
    replica: &Replica,
    request: RequestId,
) -> Result<Launched> {
    let identity = workload.replica_environment(replica);
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(request.as_uuid());
    run.launch.environment.extend(identity.clone());
    let mut mounts = revision.mounts.clone();
    if revision.spec.stateful() {
        match context
            .store
            .replica_volumes(workload, &revision.spec, replica.ordinal)?
        {
            ClaimVolumes::Ready(claimed) => mounts.extend(claimed),
            ClaimVolumes::Waiting(reason) => return Ok(Launched::Waiting(Some(reason))),
            ClaimVolumes::Missing { existing } => {
                return create_volumes(context, workload, revision, replica, &existing);
            }
        }
    }

    run.launch.mounts = mounts
        .iter()
        .map(|mount| VolumeMountRequest {
            volume: mount.volume.to_string(),
            target: mount.target.clone(),
            read_only: mount.read_only,
        })
        .collect();
    if let Some(creation) = context.store.replay_create_run(request, &run)? {
        return Ok(Launched::Created(Box::new(creation)));
    }

    let Some((manifest, mut spec)) = resolved(context, revision)? else {
        return Ok(Launched::Waiting(None));
    };
    if fault::run_blocked(context.root, "run_prepared", request)? {
        return Ok(Launched::Waiting(None));
    }

    let _guard = ArtifactCache::open(context.root).try_lock()?;
    spec.name.clone_from(&run.name);
    spec.environment.extend(identity);
    spec.mounts = mounts;
    let destination = match &revision.spec.placement {
        Placement::Local => {
            fault::service_capacity(context.root, request)?;
            Destination::Local
        }
        // A system replica belongs to its worker.
        Placement::Cluster(rules) => {
            spec.placement = rules.clone();
            replica
                .node
                .map_or(Destination::Scheduled, Destination::Worker)
        }
    };
    let instance = NewInstance::new(request, spec).run(NamedCreation { run, manifest });
    Ok(Launched::Created(Box::new(
        context.create_instance(instance, destination)?,
    )))
}

// The revision's image manifest and resolved spec, once its image is ready.
fn resolved(
    context: &mut Context<'_>,
    revision: &Revision,
) -> Result<Option<(ContentDigest, InstanceSpec)>> {
    let source = context.store.request_revision_source(revision.id)?;
    match source.state {
        AcquisitionState::Ready {
            manifest, resolved, ..
        } => Ok(Some((manifest, *resolved))),
        AcquisitionState::Failed { reason } => Err(Error::internal(reason)),
        _ => Ok(None),
    }
}

// Makes the volumes a stateful replica lacks: beside the ones it has, or, on
// its first start, on the worker the scheduler picks for it.
fn create_volumes(
    context: &mut Context<'_>,
    workload: &Workload,
    revision: &Revision,
    replica: &Replica,
    existing: &[Volume],
) -> Result<Launched> {
    let worker = match (existing.first(), &revision.spec.placement) {
        (Some(volume), _) => volume.worker,
        (None, Placement::Local) => None,
        (None, Placement::Cluster(rules)) => {
            let Some((_, mut spec)) = resolved(context, revision)? else {
                return Ok(Launched::Waiting(None));
            };
            spec.placement = rules.clone();
            let candidates = placement_candidates(context.store, context.root)?;
            Some(
                context
                    .store
                    .place_replica(workload.id, &revision.spec, &spec, &candidates)?,
            )
        }
    };
    context
        .store
        .create_replica_volumes(workload.id, &revision.spec, replica.ordinal, worker)?;
    Ok(Launched::Waiting(Some(format!(
        "creating the volumes of replica {}",
        replica.ordinal
    ))))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use capsid_controller::testing;
    use capsid_core::{Category, testing::Result};
    use capsid_host::StateLayout;
    use capsid_model::{
        RequestId, Valid,
        time::UnixMillis,
        workload::{AcquisitionState, Kind, Spec},
    };
    use capsid_placement::reservation::Reservations;
    use capsid_store::testing::{image_id, spec};

    use super::launch;

    #[test]
    fn test_pinned_jobs_and_services_wait_for_capacity_without_allocating_attempts() -> Result {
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
        let mut definition: Spec = serde_json::from_value(serde_json::json!({
            "name":"waiting", "kind":"job", "image":"python", "egress":"none", "replicas":1,
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        definition.template.kind = kind;
        let job = store.deploy_workload(
            RequestId::new(),
            Valid::create(definition)?,
            UnixMillis::now(),
        )?;
        let revision = store.find_workload_revision(job.revision)?;
        let mut resolved = spec("waiting");
        resolved.image = image_id('a');
        resolved.egress = revision.spec.launch.egress;
        let source = store.request_revision_source(job.revision)?;
        store.observe_revision_source(
            &source,
            AcquisitionState::Ready {
                manifest: image_id('b'),
                resolved: Box::new(resolved.clone()),
            },
        )?;
        fs::create_dir_all(root.image(&resolved.image))?;
        fs::write(
            root.image(&resolved.image).manifest(),
            capsid_artifact::testing::manifest("unopened.ext4", &image_id('0'), 1, "/bin/true")?,
        )?;
        core.worker.reserve_auxiliary(Some(Reservations {
            memory_mib: capsid_host::host_memory()?.total_mib,
            disk_bytes: 0,
        }));
        let replica = job.replicas.first().ok_or("missing replica")?;
        let run_request = replica.run_request;
        for _ in 0..2 {
            let revision = core.store.find_workload_revision(job.revision)?;
            match launch(&mut core.context()?, &job, &revision, replica, run_request) {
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
        Ok(())
    }
}
