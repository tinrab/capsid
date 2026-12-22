use capsid_core::testing::Result;
use capsid_model::{
    CheckpointId, Instance, InstanceSpec, Name, NamedCreation, ObservedState, RequestId,
    SleepReason, Valid,
    checkpoint::{Checkpoint, State as CheckpointState},
    time::UnixMillis,
    volume,
    workload::{AcquisitionState, Spec, State, Workload},
};
use capsid_protocol::ContentDigest;

use crate::{
    ClaimVolumes, ControllerStore,
    testing::{new_instance, node, small_spec},
};

pub const NOW: UnixMillis = UnixMillis::from_ms(1_800_000_000_000);

// Deploys `spec`, a service with one replica, and runs that replica.
pub fn service(store: &mut ControllerStore, spec: Spec) -> Result<(Workload, Instance)> {
    let name = spec.template.name.clone();
    let workload = store.deploy_workload(RequestId::new(), Valid::create(spec)?, NOW)?;
    let revision = store.find_workload_revision(workload.revision)?;
    if revision.spec.stateful() {
        store.create_replica_volumes(workload.id, &revision.spec, 0, node(), NOW)?;
        for volume in store.list_volumes()? {
            store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
        }
    }

    let ClaimVolumes::Ready(mounts) = store.replica_volumes(&workload, &revision.spec, 0)? else {
        return Err("the claim's volume is not ready".into());
    };
    let request = workload.replicas[0].run_request;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(request.as_uuid());
    let resolved = InstanceSpec {
        sleep_after_ms: run.sleep_after_ms,
        private_network: run.launch.private_network.clone(),
        exposed_ports: run.launch.exposed_ports.clone(),
        published_ports: run.launch.published_ports.clone(),
        mounts,
        ..small_spec(run.name.as_str())
    };
    let manifest = ContentDigest::read(b"manifest".as_slice())?;
    let source = store.request_revision_source(revision.id)?;
    store.observe_revision_source(
        &source,
        AcquisitionState::Ready {
            manifest: manifest.clone(),
            resolved: Box::new(resolved.clone()),
        },
    )?;
    let created = store
        .create_instance(new_instance(request, resolved).run(NamedCreation { run, manifest }))?
        .instance;
    let instance = observe_running(store, &created)?;
    store.observe_replica(
        workload.id,
        workload.replicas[0].id,
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
        NOW,
    )?;
    store.reconcile_workload(workload.id, NOW)?;
    Ok((store.find_workload(&name)?, instance))
}

// Creates the instance of replica `index` of `workload` and binds it, running
// and ready.
pub fn bind_replica(
    store: &mut ControllerStore,
    workload: &Workload,
    index: usize,
) -> Result<Instance> {
    let replica = &workload.replicas[index];
    let revision = store.find_workload_revision(replica.revision)?;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(replica.run_request.as_uuid());
    let resolved = small_spec(run.name.as_str());
    let manifest = ContentDigest::read(b"manifest".as_slice())?;
    let created = store
        .create_instance(
            new_instance(replica.run_request, resolved).run(NamedCreation { run, manifest }),
        )?
        .instance;
    let instance = observe_running(store, &created)?;
    store.observe_replica(
        workload.id,
        replica.id,
        &replica.state,
        State::Bound {
            instance: instance.id,
        },
        NOW,
    )?;
    Ok(instance)
}

pub fn observe_running(store: &mut ControllerStore, instance: &Instance) -> Result<Instance> {
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
        UnixMillis::now(),
    )?;
    Ok(store.find_instance(instance.id)?)
}

// What the source worker and the checkpoint poll report once the capture is
// written and the sandbox stopped.
pub fn captured(store: &mut ControllerStore, id: CheckpointId) -> Result<Checkpoint> {
    let mut record = store.find_checkpoint(id)?;
    record.state = CheckpointState::Captured;
    store.observe_checkpoint(&record, NOW)?;
    store.observe_instance(
        record.instance,
        record.source_attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    record.state = CheckpointState::Ready;
    store.observe_checkpoint(&record, NOW)?;
    Ok(record)
}

pub fn fall_asleep(store: &mut ControllerStore, instance: &Instance) -> Result<Instance> {
    let request = RequestId::new();
    let current = store.sleep_instance(instance.id, request, SleepReason::Requested, NOW)?;
    captured(store, checkpoint_of(&current)?)?;
    Ok(store.find_instance(instance.id)?)
}

pub fn checkpoint_of(instance: &Instance) -> Result<CheckpointId> {
    Ok(instance
        .sleep
        .as_ref()
        .ok_or("the sandbox is awake")?
        .checkpoint)
}
