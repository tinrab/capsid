use capsid_core::Category;
use capsid_model::{Runtime, Valid, time::UnixMillis};
use capsid_protocol::copy;

use crate::{
    controller::tests::*,
    testing::{new_instance, node},
};

#[test]
fn test_volume_location_binds_replays_and_partitions_provisioning_capacity() -> Result {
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
    for index in 0..volume::MAX_PROVISIONING_JOBS {
        store.create_volume(
            RequestId::new(),
            Valid::create(volume::Spec {
                name: valid_name(format!("local-{index}")),
                ..spec.clone()
            })?,
            node(),
            UnixMillis::now(),
        )?;
    }
    assert!(matches!(
        store.create_volume(RequestId::new(), Valid::create(volume::Spec {
                name: valid_name("excess"),
                ..spec.clone()
            })?, node(), UnixMillis::now()),
        Err(ref error) if error.is_busy()
    ));
    store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            name: valid_name("remote-two"),
            ..spec.clone()
        })?,
        worker,
        UnixMillis::now(),
    )?;
    assert!(matches!(
        store.create_volume(RequestId::new(), Valid::create(volume::Spec {
                name: valid_name("remote-excess"),
                ..spec.clone()
            })?, worker, UnixMillis::now()),
        Err(ref error) if error.is_busy()
    ));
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
    store.observe_volume(volume.id, volume::State::Ready)?;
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
fn test_upload_bindings_survive_removal_and_reopen_and_keep_existing_receipts_at_capacity() -> Result
{
    let temporary = tempfile::tempdir()?;
    let path = StateRoot::new(temporary.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let original = store
        .create_instance(new_instance(RequestId::new(), spec("copy")))?
        .instance;
    let action = copy::Action::Upload {
        path: b"/data".to_vec(),
        identity: capsid_protocol::ContentDigest::of(b"a"),
        durable: true,
    };
    let first = RequestId::new();
    store.bind_copy(first, original.id, &action)?;
    for _ in 1..copy::MAX_HISTORY {
        store.bind_copy(RequestId::new(), original.id, &action)?;
    }
    assert!(
        store
            .bind_copy(RequestId::new(), original.id, &action)
            .is_err()
    );
    store.bind_copy(first, original.id, &action)?;
    let changed = copy::Action::Upload {
        path: b"/another".to_vec(),
        identity: capsid_protocol::ContentDigest::of(b"a"),
        durable: true,
    };
    assert!(store.bind_copy(first, original.id, &changed).is_err());
    store.observe_instance(
        original.id,
        original.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request_operation(original.id, RequestId::new(), OperationKind::Remove)?;
    store.observe_instance(original.id, original.attempt, ObservedState::Removed)?;
    drop(store);
    let mut reopened = ControllerStore::open(&Authority::isolated(&path)?)?;
    let replacement = reopened
        .create_instance(new_instance(RequestId::new(), spec("copy")))?
        .instance;
    assert_ne!(replacement.id, original.id);
    assert!(reopened.bind_copy(first, replacement.id, &action).is_err());
    reopened.bind_copy(first, original.id, &action)?;
    reopened.bind_copy(RequestId::new(), replacement.id, &action)?;
    Ok(())
}

#[test]
fn test_volume_requests_retain_identity_through_capacity_limits_deletion_and_name_reuse() -> Result
{
    let mut store = testing::store()?;
    let spec = volume::Spec {
        runtime: Default::default(),
        filesystem: volume::Filesystem::Ext4,
        name: valid_name("data"),
        size_mib: 32,
        uid: 1001,
        gid: 1002,
    };
    let request = RequestId::new();
    let first = store.create_volume(
        request,
        Valid::create(spec.clone())?,
        node(),
        UnixMillis::now(),
    )?;
    assert_eq!(
        store
            .create_volume(
                request,
                Valid::create(spec.clone())?,
                node(),
                UnixMillis::now()
            )?
            .id,
        first.id
    );
    let mut changed = spec.clone();
    changed.uid = 0;
    assert!(
        store
            .create_volume(request, Valid::create(changed)?, node(), UnixMillis::now())
            .is_err()
    );
    assert!(
        store
            .create_volume(
                RequestId::new(),
                Valid::create(spec.clone())?,
                node(),
                UnixMillis::now()
            )
            .is_err()
    );
    let second = store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            name: valid_name("second"),
            ..spec.clone()
        })?,
        node(),
        UnixMillis::now(),
    )?;
    assert!(matches!(
        store.create_volume(RequestId::new(), Valid::create(volume::Spec {
                name: valid_name("third"),
                ..spec.clone()
            })?, node(), UnixMillis::now()),
        Err(ref error) if error.is_busy()
    ));
    store.observe_volume(first.id, volume::State::Ready)?;
    store.observe_volume(second.id, volume::State::Ready)?;
    let removed_request = RequestId::new();
    assert_eq!(
        store
            .remove_volume("data", removed_request, UnixMillis::now())?
            .state,
        volume::State::Deleting
    );
    assert!(!store.observe_volume(first.id, volume::State::Ready)?);
    store.observe_volume(first.id, volume::State::Removed)?;
    assert!(matches!(
        store.find_volume("data"),
        Err(ref error) if error.is_not_found()
    ));
    assert_eq!(
        store
            .remove_volume("data", removed_request, UnixMillis::now())?
            .id,
        first.id
    );
    assert_eq!(
        store
            .remove_volume(first.id.to_string(), removed_request, UnixMillis::now())?
            .id,
        first.id
    );
    assert!(matches!(
        store.remove_volume("different", removed_request, UnixMillis::now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    let replacement = store.create_volume(
        RequestId::new(),
        Valid::create(spec.clone())?,
        node(),
        UnixMillis::now(),
    )?;
    assert_ne!(replacement.id, first.id);
    assert_eq!(
        store
            .create_volume(request, Valid::create(spec)?, node(), UnixMillis::now())?
            .state,
        volume::State::Removed
    );
    assert_eq!(
        store
            .remove_volume("data", removed_request, UnixMillis::now())?
            .id,
        first.id
    );
    assert_eq!(store.find_volume("data")?.id, replacement.id);
    assert_eq!(store.find_volume("data")?.state, volume::State::Creating);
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
    store.observe_volume(volume.id, volume::State::Ready)?;
    let mut input = named("pending")?.run;
    input.launch.mounts = vec![VolumeMountRequest {
        volume: "data".into(),
        target: "/data".into(),
        read_only: false,
    }];
    let request = RequestId::new();
    let source = RunSource::Preparation {
        preparation: PreparationId::new(),
    };
    let intent = store.begin_run(request, input.clone(), source.clone())?;
    assert_eq!(intent.mounts[0].volume, volume.id);
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert!(
        store
            .remove_volume("data", RequestId::new(), UnixMillis::now())
            .is_err()
    );
    store.cancel_run(request)?;
    let mut selected = spec("retained");
    selected.mounts = intent.mounts.clone();
    let instance = store
        .create_instance(new_instance(RequestId::new(), selected))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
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
    store.request_operation(instance.id, RequestId::new(), OperationKind::Remove)?;
    store.observe_instance(instance.id, instance.attempt, ObservedState::Removed)?;
    store.remove_volume("data", RequestId::new(), UnixMillis::now())?;
    store.observe_volume(volume.id, volume::State::Removed)?;
    let replacement = store.create_volume(
        RequestId::new(),
        Valid::create(allocation)?,
        node(),
        UnixMillis::now(),
    )?;
    store.observe_volume(replacement.id, volume::State::Ready)?;
    assert_eq!(
        store
            .begin_run(request, input.clone(), source.clone())?
            .mounts[0]
            .volume,
        volume.id
    );
    let next = store.begin_run(RequestId::new(), input, source)?;
    assert_eq!(next.mounts[0].volume, replacement.id);
    Ok(())
}
