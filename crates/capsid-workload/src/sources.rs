use capsid_cluster_registry::placement::{placement_candidates, restore_candidates};
use capsid_controller::{Context, LaunchImage};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    InstanceSpec, Name, RequestId, VolumeMountRequest,
    api::Creation,
    checkpoint::{Checkpoint, State},
    image::Image,
    volume::Volume,
    workload::{Acquisition, AcquisitionState, Replica, Revision, Workload},
};
use capsid_protocol::reason;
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
    image: &Image,
) -> Result<()> {
    let mut resolved = revision.spec.run(revision.id).resolve(image)?;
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
            resolved: Box::new(resolved),
        },
    )?;
    Ok(())
}

fn advance(context: &mut Context<'_>, revision: &Revision, source: &Acquisition) -> Result<()> {
    let project = context.store.find_workload(revision.workload)?.project;
    match context.launch_image(project, &revision.spec.launch, source.request_id)? {
        LaunchImage::Ready(image) => pin(context.store, revision, source, &image),
        LaunchImage::Waiting(stage) => Ok(context
            .store
            .observe_revision_source(source, AcquisitionState::Acquiring { stage })?),
    }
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

    let mut rebuild = None;
    if revision.spec.stateful() {
        match context
            .store
            .replica_volumes(workload, &revision.spec, replica.ordinal)?
        {
            ClaimVolumes::Ready {
                mounts: claimed,
                rebuild: replaceable,
            } => {
                mounts.extend(claimed);
                rebuild = replaceable;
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

    let Some(mut spec) = resolved(context, revision)? else {
        return Ok(Launched::Waiting(None));
    };
    if fault::blocked(context.root, "run_prepared", request)? {
        return Ok(Launched::Waiting(None));
    }

    spec.name.clone_from(&run.name);
    spec.environment.extend(identity);
    spec.mounts = mounts;
    spec.rebuild = rebuild;
    fault::service_capacity(context.root, request)?;
    let instance = NewInstance::new(request, spec, context.wall).run(run);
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
            size_mib: claim.size_mib,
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

// The revision's spec with the image it resolved to, once that one is there.
fn resolved(context: &mut Context<'_>, revision: &Revision) -> Result<Option<InstanceSpec>> {
    let source = context.store.request_revision_source(revision.id)?;
    match source.state {
        AcquisitionState::Ready { resolved } => Ok(Some(*resolved)),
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
        let Some(spec) = resolved(context, revision)? else {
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
