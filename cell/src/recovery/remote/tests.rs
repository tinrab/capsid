use std::{error::Error, fs, num::NonZeroU64};

use super::*;
use crate::{
    disk::{Disk, DiskClaims},
    domain::{InstanceSpec, ObservedState, OperationKind, RequestId},
    execution::{Observation, command_receipt},
    host::StateLayout,
    recovery::{self, Blocker, tests},
    store::{ControllerStore, NewInstance},
    volume::{Filesystem, VolumeSpec, VolumeState},
    worker::{CleanupState, WorkerRecord},
};

type Result = std::result::Result<(), Box<dyn Error>>;

fn spec() -> std::result::Result<InstanceSpec, serde_json::Error> {
    serde_json::from_value(serde_json::json!({
        "name":"remote", "image":"a".repeat(64), "argv":["/bin/true"], "environment":{},
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))
}

#[test]
fn test_requested_stop_requires_accepted_remote_termination_and_retains_disk_dependency() -> Result
{
    let root = tests::node()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let node = NodeId::new();
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec()?).on(node))?
        .instance;
    let first = recovery::inspect(root.path())?;
    assert!(!first.quiescent);
    assert!(matches!(
        first.blockers.as_slice(),
        [Blocker::RemoteExecution { .. }]
    ));
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    assert!(!recovery::inspect(root.path())?.quiescent);
    let command = store.worker_command(node, None)?.ok_or("no command")?;
    store.worker_command(node, Some(&command_receipt(&command)?))?;
    let mut stopped = command.instance.clone();
    stopped.observed = ObservedState::Stopped { outcome: None };
    store.worker_observation(
        node,
        &Observation {
            sequence: NonZeroU64::MIN,
            command_sequence: command.sequence,
            ownership: Some(WorkerRecord {
                instance: stopped.id,
                attempt: stopped.attempt,
                host_boot_id: "worker-boot".into(),
                supervisor: None,
                observed: stopped.observed.clone(),
                cleanup: CleanupState::TerminationConfirmed,
            }),
            instance: stopped,
            management: Vec::new(),
            collected: Vec::new(),
            completion: None,
        },
    )?;
    let report = recovery::inspect(root.path())?;
    assert!(report.quiescent);
    assert_eq!(report.disks, 0);
    assert_eq!(report.remote_instances.len(), 1);
    assert_eq!(
        report.remote_instances[0].cleanup,
        Some(CleanupState::TerminationConfirmed)
    );
    Ok(())
}

#[test]
fn test_rolled_back_projection_cannot_hide_new_remote_execution() -> Result {
    let root = tests::node()?;
    let path = root.path().controller_db();
    let old = fs::read(&path)?;
    {
        let mut store = ControllerStore::open(&path)?;
        store.create_instance(NewInstance::new(RequestId::new(), spec()?).on(NodeId::new()))?;
    }
    fs::write(&path, &old)?;
    let error = recovery::inspect(root.path())
        .err()
        .ok_or("stale projection granted quiescence")?;
    assert!(error.to_string().contains("accepted history"), "{error}");
    assert_eq!(fs::read(&path)?, old);
    drop(ControllerStore::open(&path)?);
    assert!(!recovery::inspect(root.path())?.quiescent);
    Ok(())
}

#[test]
fn test_remote_deletion_ignores_controller_disk_release_and_retains_storage_dependency() -> Result {
    let root = tests::node()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let node = NodeId::new();
    let volume = store.create_volume_on(
        RequestId::new(),
        VolumeSpec {
            runtime: Default::default(),
            filesystem: Filesystem::Ext4,
            name: "data".into(),
            size_mib: 32,
            uid: 0,
            gid: 0,
        },
        Some(node),
    )?;
    assert!(!recovery::inspect(root.path())?.quiescent);
    store.observe_volume(volume.id, VolumeState::Ready)?;
    let ready = recovery::inspect(root.path())?;
    assert!(ready.quiescent && ready.remote_instances.is_empty() && ready.disks == 0);
    assert_eq!(ready.remote_volumes.len(), 1);
    assert_eq!(ready.remote_volumes[0].node, node);
    assert_eq!(ready.remote_volumes[0].volume, volume.id);
    assert_eq!(ready.remote_volumes[0].state, VolumeState::Ready);
    // A released controller-local claim is real local proof, never remote proof.
    let mut local =
        DiskClaims::acquire(root.path(), vec![Disk::Volume(volume.id)], volume.attempt)?;
    local.release()?;
    store.remove_volume("data", RequestId::new())?;
    let deleting = recovery::inspect(root.path())?;
    assert!(!deleting.quiescent);
    assert!(deleting.blockers.iter().any(|blocker| matches!(blocker, Blocker::RemoteVolume { node: owner, volume: id, .. } if *owner == node && *id == volume.id)));
    assert_eq!(deleting.remote_volumes[0].state, VolumeState::Deleting);
    store.observe_volume(volume.id, VolumeState::Removed)?;
    let removed = recovery::inspect(root.path())?;
    assert!(removed.quiescent && removed.remote_volumes.is_empty());
    Ok(())
}

#[test]
fn test_remote_failure_requires_cleanup_even_when_controller_local_claim_is_available() -> Result {
    let root = tests::node()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let volume = store.create_volume_on(
        RequestId::new(),
        VolumeSpec {
            runtime: Default::default(),
            filesystem: Filesystem::Ext4,
            name: "failed".into(),
            size_mib: 32,
            uid: 0,
            gid: 0,
        },
        Some(NodeId::new()),
    )?;
    store.observe_volume(
        volume.id,
        VolumeState::Failed {
            reason: "formatter result unknown".into(),
        },
    )?;
    let mut local =
        DiskClaims::acquire(root.path(), vec![Disk::Volume(volume.id)], volume.attempt)?;
    local.release()?;
    let failed = recovery::inspect(root.path())?;
    assert!(!failed.quiescent);
    assert!(failed.blockers.iter().any(
        |blocker| matches!(blocker, Blocker::RemoteVolume { volume: id, .. } if *id == volume.id)
    ));
    assert!(matches!(
        failed.remote_volumes[0].state,
        VolumeState::Failed { .. }
    ));
    Ok(())
}

#[test]
fn test_remote_volume_catalogue_cannot_claim_a_controller_local_directory() -> Result {
    let root = tests::node()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let volume = store.create_volume_on(
        RequestId::new(),
        VolumeSpec {
            runtime: Default::default(),
            filesystem: Filesystem::Ext4,
            name: "remote".into(),
            size_mib: 32,
            uid: 0,
            gid: 0,
        },
        Some(NodeId::new()),
    )?;
    store.observe_volume(volume.id, VolumeState::Ready)?;
    let directory = root.path().join("volumes").join(volume.id.to_string());
    fs::create_dir_all(&directory)?;
    fs::write(directory.join("unrecognized"), b"preserve")?;
    let report = recovery::inspect(root.path())?;
    assert!(!report.quiescent);
    assert!(
        report
            .blockers
            .iter()
            .any(|blocker| matches!(blocker, Blocker::Volume { id } if *id == volume.id))
    );
    assert_eq!(fs::read(directory.join("unrecognized"))?, b"preserve");
    Ok(())
}
