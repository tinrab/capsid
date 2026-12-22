use std::{fs, num::NonZeroU64};

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_disk::{Disk, DiskClaims};
use capsid_host::StateRoot;
use capsid_model::{
    ObservedState, OperationKind, RequestId, Valid,
    execution::Observation,
    time::{BootId, UnixMillis},
    volume::{Filesystem, Spec, State},
    worker::{CleanupState, WorkerRecord},
};
use capsid_store::{
    ControllerStore,
    testing::{new_instance, small_spec, valid_name},
};

use super::*;
use crate::{Blocker, tests};

#[test]
fn test_requested_stop_requires_accepted_remote_termination_and_retains_disk_dependency() -> Result
{
    let root = tests::node()?;
    let state = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let node = NodeId::new();
    let instance = store
        .create_instance(new_instance(RequestId::new(), small_spec("remote")).on(node))?
        .instance;
    let first = crate::inspect(&state)?;
    assert!(!first.quiescent);
    assert!(matches!(
        first.blockers.as_slice(),
        [Blocker::RemoteExecution { .. }]
    ));
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert!(!crate::inspect(&state)?.quiescent);
    let command = store.worker_command(node, None)?.ok_or("no command")?;
    store.worker_command(node, Some(&command.receipt()?))?;
    let mut stopped = command.instance.clone();
    stopped.observed = ObservedState::Stopped { outcome: None };
    store.worker_observation(
        node,
        &Observation {
            checkpoints: Vec::new(),
            lease: None,
            sequence: NonZeroU64::MIN,
            command_sequence: command.sequence,
            ownership: Some(WorkerRecord {
                instance: stopped.id,
                attempt: stopped.attempt,
                host_boot_id: BootId::new(),
                supervisor: None,
                observed: stopped.observed.clone(),
                cleanup: CleanupState::TerminationConfirmed,
            }),
            instance: stopped,
            management: Vec::new(),
            collected: Vec::new(),
            held: None,
            completion: None,
        },
        UnixMillis::from_ms(1),
    )?;
    let report = crate::inspect(&state)?;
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
    let state = StateRoot::new(root.path());
    let path = state.controller_db();
    let old = fs::read(&path)?;
    {
        let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
        store.create_instance(
            new_instance(RequestId::new(), small_spec("remote")).on(NodeId::new()),
        )?;
    }
    fs::write(&path, &old)?;
    let error = crate::inspect(&state)
        .err()
        .ok_or("stale projection granted quiescence")?;
    assert!(error.to_string().contains("accepted history"), "{error}");
    assert_eq!(fs::read(&path)?, old);
    drop(ControllerStore::open(&Authority::isolated(&path)?)?);
    assert!(!crate::inspect(&state)?.quiescent);
    Ok(())
}

#[test]
fn test_remote_deletion_ignores_controller_disk_release_and_retains_storage_dependency() -> Result {
    let root = tests::node()?;
    let state_root = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state_root.controller_db())?)?;
    let node = NodeId::new();
    let volume = store.create_volume(
        RequestId::new(),
        Valid::create(Spec {
            runtime: Default::default(),
            filesystem: Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        node,
        UnixMillis::now(),
    )?;
    assert!(!crate::inspect(&state_root)?.quiescent);
    store.observe_volume(volume.id, State::Ready, UnixMillis::now())?;
    let ready = crate::inspect(&state_root)?;
    assert!(ready.quiescent && ready.remote_instances.is_empty() && ready.disks == 0);
    assert_eq!(ready.remote_volumes.len(), 1);
    assert_eq!(ready.remote_volumes[0].node, node);
    assert_eq!(ready.remote_volumes[0].volume, volume.id);
    assert_eq!(ready.remote_volumes[0].state, State::Ready);
    // A released controller-local claim is real local proof, never remote proof.
    let mut local =
        DiskClaims::acquire(&state_root, vec![Disk::Volume(volume.id)], volume.attempt)?;
    local.release()?;
    store.remove_volume("data", RequestId::new(), UnixMillis::now())?;
    let deleting = crate::inspect(&state_root)?;
    assert!(!deleting.quiescent);
    assert!(deleting.blockers.iter().any(|blocker| matches!(blocker, Blocker::RemoteVolume { node: owner, volume: id, .. } if *owner == node && *id == volume.id)));
    assert_eq!(deleting.remote_volumes[0].state, State::Deleting);
    store.observe_volume(volume.id, State::Removed, UnixMillis::now())?;
    let removed = crate::inspect(&state_root)?;
    assert!(removed.quiescent && removed.remote_volumes.is_empty());
    Ok(())
}

#[test]
fn test_remote_failure_requires_cleanup_even_when_controller_local_claim_is_available() -> Result {
    let root = tests::node()?;
    let state_root = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state_root.controller_db())?)?;
    let volume = store.create_volume(
        RequestId::new(),
        Valid::create(Spec {
            runtime: Default::default(),
            filesystem: Filesystem::Ext4,
            name: valid_name("failed"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        NodeId::new(),
        UnixMillis::now(),
    )?;
    store.observe_volume(
        volume.id,
        State::Failed {
            reason: "formatter result unknown".into(),
        },
        UnixMillis::now(),
    )?;
    let mut local =
        DiskClaims::acquire(&state_root, vec![Disk::Volume(volume.id)], volume.attempt)?;
    local.release()?;
    let failed = crate::inspect(&state_root)?;
    assert!(!failed.quiescent);
    assert!(failed.blockers.iter().any(
        |blocker| matches!(blocker, Blocker::RemoteVolume { volume: id, .. } if *id == volume.id)
    ));
    assert!(matches!(
        failed.remote_volumes[0].state,
        State::Failed { .. }
    ));
    Ok(())
}

#[test]
fn test_remote_volume_catalogue_cannot_claim_a_controller_local_directory() -> Result {
    let root = tests::node()?;
    let state = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let volume = store.create_volume(
        RequestId::new(),
        Valid::create(Spec {
            runtime: Default::default(),
            filesystem: Filesystem::Ext4,
            name: valid_name("remote"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        NodeId::new(),
        UnixMillis::now(),
    )?;
    store.observe_volume(volume.id, State::Ready, UnixMillis::now())?;
    let directory = root.path().join("volumes").join(volume.id.to_string());
    fs::create_dir_all(&directory)?;
    fs::write(directory.join("unrecognized"), b"preserve")?;
    let report = crate::inspect(&state)?;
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
