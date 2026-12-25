use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    Launch, NodeId, ObservedState, OperationKind, PreparationId, ProjectId, RequestId, RunSpec,
    Runtime, Valid, VolumeMount, VolumeMountRequest, run::RunSource, standby::Standby,
    time::UnixMillis, volume,
};

use crate::{
    ControllerStore,
    controller::volumes::validate_placed_mounts,
    testing::{self, new_instance, node, spec, valid_name},
};

#[test]
fn test_volume_location_binds_and_replays() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let worker = NodeId::new();
    let request = RequestId::new();
    let spec = volume::Spec {
        runtime: Default::default(),
        filesystem: volume::Filesystem::Ext4,
        name: valid_name("remote"),
        size_mib: 32,
        uid: 0,
        gid: 0,
    };
    let first = store.create_volume(
        request,
        Valid::create(spec.clone())?,
        worker,
        UnixMillis::now(),
    )?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store
            .create_volume(
                request,
                Valid::create(spec.clone())?,
                worker,
                UnixMillis::now()
            )?
            .id,
        first.id
    );
    let changed = NodeId::new();
    assert!(matches!(
        store.create_volume(request, Valid::create(spec.clone())?, changed, UnixMillis::now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert!(matches!(
        store.replay_create_volume(request, &Valid::create(spec.clone())?.into(), Some(changed)),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(store.find_volume(first.id)?.worker, worker);
    Ok(())
}

#[test]
fn test_mounted_volume_location_must_match_execution_target() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let volume = store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        node,
        UnixMillis::now(),
    )?;
    store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
    let mounts = [VolumeMount {
        volume: volume.id,
        target: "/data".into(),
        read_only: false,
    }];
    let placed = |runtime, worker| {
        validate_placed_mounts(
            &store.connection,
            ProjectId::DEFAULT,
            runtime,
            &mounts,
            worker,
            None,
        )
    };
    placed(Runtime::Firecracker, node)?;
    // A kernel that a customer controls may have written the file system.
    assert!(placed(Runtime::Gvisor, node).is_err());
    let wrong = NodeId::new();
    assert!(matches!(
        placed(Runtime::Firecracker, wrong),
        Err(ref error) if error.category() == Category::Conflict
    ));
    Ok(())
}

#[test]
fn test_pending_runs_pin_volume_ids_and_stopped_instances_keep_deletion_references() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let allocation = volume::Spec {
        runtime: Default::default(),
        filesystem: volume::Filesystem::Ext4,
        name: valid_name("data"),
        size_mib: 32,
        uid: 0,
        gid: 0,
    };
    let volume = store.create_volume(
        RequestId::new(),
        Valid::create(allocation.clone())?,
        node(),
        UnixMillis::now(),
    )?;
    store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
    let mut input = RunSpec {
        name: valid_name("pending"),
        auto_remove: false,
        sleep_after_ms: None,
        standby: Standby::None,
        standby_every_ms: None,
        launch: Launch::new("local-name".to_owned()),
    };
    input.launch.mounts = vec![VolumeMountRequest {
        volume: "data".into(),
        target: "/data".into(),
        read_only: false,
    }];
    let request = RequestId::new();
    let source = RunSource::Preparation {
        preparation: PreparationId::new(),
    };
    let intent = store.begin_run(request, input.clone(), source.clone(), UnixMillis::now())?;
    assert_eq!(intent.mounts[0].volume, volume.id);
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert!(
        store
            .remove_volume("data", RequestId::new(), UnixMillis::now())
            .is_err()
    );
    store.cancel_run(request, UnixMillis::now())?;
    let mut selected = spec("retained");
    selected.mounts = intent.mounts.clone();
    let instance = store
        .create_instance(new_instance(RequestId::new(), selected))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    assert!(
        store
            .remove_volume("data", RequestId::new(), UnixMillis::now())
            .is_err()
    );
    let aliased = vec![
        input.launch.mounts[0].clone(),
        VolumeMountRequest {
            volume: volume.id.to_string(),
            target: "/other".into(),
            read_only: true,
        },
    ];
    assert!(
        store
            .resolve_mounts(Runtime::Firecracker, &aliased)
            .is_err()
    );
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Removed,
        UnixMillis::now(),
    )?;
    store.remove_volume("data", RequestId::new(), UnixMillis::now())?;
    store.observe_volume(volume.id, volume::State::Removed, UnixMillis::now())?;
    let replacement = store.create_volume(
        RequestId::new(),
        Valid::create(allocation)?,
        node(),
        UnixMillis::now(),
    )?;
    store.observe_volume(replacement.id, volume::State::Ready, UnixMillis::now())?;
    assert_eq!(
        store
            .begin_run(request, input.clone(), source.clone(), UnixMillis::now())?
            .mounts[0]
            .volume,
        volume.id
    );
    let next = store.begin_run(RequestId::new(), input, source, UnixMillis::now())?;
    assert_eq!(next.mounts[0].volume, replacement.id);
    Ok(())
}
