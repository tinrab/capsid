use capsid_core::testing::Result;
use capsid_model::{
    Name, NamedCreation, ReplicaId, Valid, script::HOST_WORKLOAD, time::UnixMillis,
    workload::AcquisitionState,
};
use capsid_protocol::ContentDigest;

use crate::{
    ControllerStore, NewInstance,
    testing::{new_instance, small_spec},
};

// Raises the replicas of the project's script host by one, and returns the
// new replica with the instance that launches it. The project needs a script
// or a script durable class for its host to exist.
pub fn script_host_replica(
    store: &mut ControllerStore,
) -> Result<(ReplicaId, NewInstance<'static>)> {
    let status = store.script_host()?;
    let mut settings = status.settings;
    settings.replicas = u16::try_from(status.instances.len() + 1)?;
    settings.max_replicas = settings.replicas;
    store.set_script_host(Valid::create(settings)?)?;
    store.reconcile_script_hosts(UnixMillis::from_ms(0))?;
    let workload = store.find_workload(HOST_WORKLOAD)?;
    let mut free = None;
    for replica in &workload.replicas {
        if store.get_creation(replica.run_request)?.is_none() {
            free = Some((replica.id, replica.run_request));
            break;
        }
    }

    let (replica, request) = free.ok_or("the script host has no replica to launch")?;
    let revision = store.find_workload_revision(workload.revision)?;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(request.as_uuid());
    let resolved = small_spec(run.name.as_str());
    let manifest = ContentDigest::read(b"fixed manifest".as_slice())?;
    let source = store.request_revision_source(revision.id)?;
    store.observe_revision_source(
        &source,
        AcquisitionState::Ready {
            manifest: manifest.clone(),
            resolved: Box::new(resolved.clone()),
        },
    )?;
    Ok((
        replica,
        new_instance(request, resolved).run(NamedCreation { run, manifest }),
    ))
}
