use capsid_artifact::ArtifactCache;
use capsid_cluster_registry::placement::{placement_candidates, restore_candidates};
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    InstanceSpec, Name, NamedCreation, RequestId, VolumeMountRequest,
    api::Creation,
    checkpoint::{Checkpoint, State},
    image::PreparedRecord,
    run::RunStage,
    volume::Volume,
    workload::{Acquisition, AcquisitionState, Replica, Revision, Workload},
};
use capsid_preparation::acquisition::{self, Progress, Selection};
use capsid_protocol::{ContentDigest, reason};
use capsid_store::{ClaimVolumes, ClaimedVolume, ControllerStore, NewInstance};

pub fn poll(context: &mut Context<'_>) -> Result<()> {
    for source in context.store.list_acquiring_sources()? {
        let revision = context.store.find_workload_revision(source.revision)?;
        if !context.store.group_launch_admitted(revision.workload)? {
            continue;
        }
        match advance(context, &revision, &source) {
            Ok(()) => {}
            Err(error) if error.is_infrastructure() => return Err(error),
            Err(error) if error.is_busy() => {}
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
    let mut resolved = revision.spec.run(revision.id).resolve(&image)?;
    resolved.mounts.clone_from(&revision.mounts);
    resolved.workspaces.clone_from(&revision.workspaces);
    // A replica restores its seed with the seed's mounts, which its claims fill.
    if let Some(record) = seed(store, revision)? {
        let manifest = record
            .manifest
            .ok_or_else(|| Error::conflict("the seed has no complete manifest"))?;
        let mut restored = resolved.clone();
        restored.mounts.clone_from(&manifest.spec.mounts);
        restored.check_restorable_as(&manifest.spec)?;
    }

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
// preparation, or a registry pull. A script host's image comes from the
// daemon's assets, whatever its launch names.
fn select(context: &mut Context<'_>, revision: &Revision, source: &Acquisition) -> Result<()> {
    let launch = &revision.spec.launch;
    let workload = context.store.find_workload(revision.workload)?;
    // Its archive goes into the cache, which takes the cache's lock.
    let provided = match workload.script_host {
        Some(_) => Some(acquisition::script_host(
            context.images,
            workload.project,
            launch.runtime,
            source.request_id,
        )?),
        None => None,
    };
    let _guard = ArtifactCache::open(context.root).try_lock()?;
    let selected = match provided {
        Some(selected) => selected,
        None => acquisition::select(
            context.images,
            &context.store.lineage(workload.project)?,
            &launch.image,
            launch.runtime,
            launch.pull_policy.unwrap_or_default(),
            source.request_id,
        )?,
    };
    let selection = match selected {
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
    // A seeded replica's volumes appear only with the instance that fills them.
    let mut seed = seed(context.store, revision)?;
    if seed.is_some()
        && let Some(creation) = context.store.get_creation(request)?
    {
        return Ok(Launched::Created(Box::new(creation)));
    }

    if revision.spec.stateful() {
        match context
            .store
            .replica_volumes(workload, &revision.spec, replica.ordinal)?
        {
            ClaimVolumes::Ready(claimed) => {
                mounts.extend(claimed);
                seed = None;
            }
            ClaimVolumes::Waiting(reason) => return Ok(Launched::Waiting(Some(reason))),
            ClaimVolumes::Missing { existing } if seed.is_some() && existing.is_empty() => {}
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
    if fault::blocked(context.root, "run_prepared", request)? {
        return Ok(Launched::Waiting(None));
    }

    let _guard = ArtifactCache::open(context.root).try_lock()?;
    spec.name.clone_from(&run.name);
    spec.environment.extend(identity);
    spec.mounts = mounts;
    fault::service_capacity(context.root, request)?;
    let instance =
        NewInstance::new(request, spec, context.wall).run(NamedCreation { run, manifest });
    if let Some(seed) = seed {
        return seeded(context, revision, replica, instance, seed);
    }

    // A system replica belongs to its worker.
    let creation = match replica.node {
        Some(node) => context.create_instance_on(instance, node)?,
        None => context.create_instance(instance)?,
    };
    Ok(Launched::Created(Box::new(creation)))
}

// The revision's seed while it is ready to fork; once it is removed, new
// replicas boot as they would without one.
fn seed(store: &ControllerStore, revision: &Revision) -> Result<Option<Checkpoint>> {
    let Some(id) = revision.seed else {
        return Ok(None);
    };
    match store.find_checkpoint(id) {
        Ok(record) => Ok(matches!(record.state, State::Ready).then_some(record)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.into()),
    }
}

// Starts a replica from its workload's seed: a fork of the checkpoint on a
// worker that can restore it, whose restore fills a new volume for each claim.
fn seeded(
    context: &mut Context<'_>,
    revision: &Revision,
    replica: &Replica,
    instance: NewInstance<'_>,
    record: Checkpoint,
) -> Result<Launched> {
    let manifest = record
        .manifest
        .as_ref()
        .ok_or_else(|| Error::conflict("the seed has no complete manifest"))?;
    let claims = revision.spec.claims(replica.ordinal);
    let mut claimed = Vec::new();
    for mount in &manifest.spec.mounts {
        let (owner, claim) = claims
            .iter()
            .find(|(_, claim)| claim.path == mount.target)
            .ok_or_else(|| Error::conflict("the seed's volumes are not the workload's claims"))?;
        claimed.push(ClaimedVolume {
            owner: owner.clone(),
            backups: claim.backups.clone(),
        });
    }

    let mut instance = instance.fork(record.id).claimed(claimed);
    instance.spec.mounts.clone_from(&manifest.spec.mounts);
    let candidates = restore_candidates(context.root, context.store, &record, manifest)?;
    if candidates.is_empty() {
        return Err(Error::busy("no online worker can restore the seed"));
    }

    let creation = context.create_instance_among(instance, &candidates)?;
    Ok(Launched::Created(Box::new(creation)))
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
    let worker = if let Some(volume) = existing.first() {
        volume.worker
    } else {
        let Some((_, spec)) = resolved(context, revision)? else {
            return Ok(Launched::Waiting(None));
        };
        let candidates = placement_candidates(context.root, context.store)?;
        context.store.place_replica(
            workload.id,
            &revision.spec,
            &spec,
            &candidates,
            context.wall,
        )?
    };
    context.store.create_replica_volumes(
        workload.id,
        &revision.spec,
        replica.ordinal,
        worker,
        context.wall,
    )?;
    Ok(Launched::Waiting(Some(format!(
        "creating the volumes of replica {}",
        replica.ordinal
    ))))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use capsid_artifact::testing::manifest;
    use capsid_controller::testing;
    use capsid_core::testing::Result;
    use capsid_host::StateRoot;
    use capsid_model::{
        RequestId, Valid,
        time::UnixMillis,
        workload::{AcquisitionState, Kind, Spec},
    };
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
        let root = StateRoot::new(temporary.path().join("node"));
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
            manifest("unopened.ext4", &image_id('0'), 1, "/bin/true")?,
        )?;
        let replica = job.replicas.first().ok_or("missing replica")?;
        let run_request = replica.run_request;
        for _ in 0..2 {
            let revision = core.store.find_workload_revision(job.revision)?;
            match launch(&mut core.context()?, &job, &revision, replica, run_request) {
                Err(error) if error.is_busy() => {}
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
        assert!(!root.attempts().exists());
        Ok(())
    }
}
