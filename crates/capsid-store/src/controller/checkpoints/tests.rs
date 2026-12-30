use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_database::records;
use capsid_host::{
    StateRoot,
    secret::{Keyring, SealingKey},
};
use capsid_model::{
    Instance, InstanceSpec, NodeId, Valid, VolumeMount, restart::Policy, time::UnixMillis, volume,
};

use crate::{
    NewInstance, NewSeal, Placement,
    controller::checkpoints::*,
    testing::{self, new_instance, spec},
};

const NOW: UnixMillis = UnixMillis::from_ms(1);

fn running(store: &mut ControllerStore, name: &str) -> Result<Instance> {
    let spec = InstanceSpec {
        argv: vec!["/app/session".into()],
        restart: Policy::UnlessStopped,
        ..spec(name)
    };
    testing::running_instance(store, new_instance(RequestId::new(), spec))
}

fn complete_capture(
    store: &mut ControllerStore,
    mut record: Checkpoint,
) -> capsid_database::Result<Checkpoint> {
    // This unit covers accepted lifecycle transactions. Native probes supply
    // the independent file and VMM evidence used by the runtime observer.
    record.state = State::Captured;
    store.observe_checkpoint(&record, NOW)?;
    store.observe_instance(
        record.instance,
        record.source_attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    record.state = State::Ready;
    store.observe_checkpoint(&record, NOW)?;
    Ok(record)
}

#[test]
fn test_checkpoint_receipts_survive_restart_and_deleted_name_reuse() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let instance = running(&mut store, "session")?;
    let create = CreateRequest {
        request_id: RequestId::new(),
        instance: "session".into(),
        name: Some("parked".into()),
        keep_running: false,
        page_cache: None,
    };
    let first = store.create_checkpoint(&create, NOW)?;
    assert_eq!(store.create_checkpoint(&create, NOW)?.id, first.id);
    assert!(
        store
            .request_operation(
                instance.id,
                RequestId::new(),
                OperationKind::Start,
                UnixMillis::now()
            )
            .is_err()
    );
    let first = complete_capture(&mut store, first)?;
    let remove = RequestId::new();
    let mut removed = store.remove_checkpoint("parked", remove, NOW)?;
    removed.state = State::Deleted;
    store.observe_checkpoint(&removed, NOW)?;
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    let current = store.find_instance("session")?;
    store.observe_instance(
        current.id,
        current.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
            changes: 0,
        },
        UnixMillis::now(),
    )?;
    let second = store.create_checkpoint(
        &CreateRequest {
            request_id: RequestId::new(),
            ..create.clone()
        },
        NOW,
    )?;
    assert_ne!(second.id, first.id);
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.create_checkpoint(&create, NOW)?.id, first.id);
    assert_eq!(store.remove_checkpoint("parked", remove, NOW)?.id, first.id);
    assert_eq!(store.find_checkpoint("parked")?.id, second.id);
    assert!(
        store
            .restore_checkpoint("parked", create.request_id, NOW)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_restore_replay_allocates_once_and_failure_suppresses_cold_retry() -> Result {
    let mut store = testing::store()?;
    let instance = running(&mut store, "session")?;
    let created = store.create_checkpoint(
        &CreateRequest {
            request_id: RequestId::new(),
            instance: "session".into(),
            name: Some("parked".into()),
            keep_running: false,
            page_cache: None,
        },
        NOW,
    )?;
    assert_eq!(
        store.find_instance("session")?.desired,
        DesiredState::Stopped
    );
    assert!(matches!(
        store.find_instance("session")?.restart.phase,
        Phase::Suspended
    ));
    complete_capture(&mut store, created)?;
    // Its worker hasn't confirmed yet that nothing of the last attempt runs.
    let request = RequestId::new();
    let waiting = store.restore_checkpoint("parked", request, NOW)?;
    assert_eq!(store.find_instance("session")?.attempt, instance.attempt);
    store.start_restore(waiting.id, NOW)?;
    let attempt = store.find_instance("session")?.attempt;
    let mut record = store.restore_checkpoint("parked", request, NOW)?;
    assert!(store.start_restore(record.id, NOW).is_err());
    assert_eq!(store.find_instance("session")?.attempt, attempt);
    assert_ne!(attempt, instance.attempt);
    record.state = State::Ready;
    record.last_error = Some("restore input became unavailable".into());
    store.observe_checkpoint(&record, NOW)?;
    let current = store.find_instance("session")?;
    assert_eq!(current.desired, DesiredState::Stopped);
    assert!(matches!(current.restart.phase, Phase::Suspended));
    assert!(matches!(
        store
            .get_operation_for_request(request, instance.id, OperationKind::Start)?
            .map(|operation| operation.state),
        Some(OperationState::Failed { .. })
    ));
    store.restore_checkpoint("parked", request, NOW)?;
    assert_eq!(store.find_instance("session")?.attempt, attempt);
    Ok(())
}

#[test]
fn test_a_fork_is_a_new_instance_whose_first_attempt_restores_the_checkpoint() -> Result {
    let mut store = testing::store()?;
    let source = running(&mut store, "session")?;
    let created = store.create_checkpoint(
        &CreateRequest {
            request_id: RequestId::new(),
            instance: "session".into(),
            name: Some("parked".into()),
            keep_running: false,
            page_cache: None,
        },
        NOW,
    )?;
    let stale = created.clone();
    let record = complete_capture(&mut store, created)?;
    let request = RequestId::new();
    let fork = store
        .create_instance(new_instance(request, spec("fork")).fork(record.id))?
        .instance;
    assert_ne!(fork.id, source.id);
    let restore = restore_source(&store.connection, fork.id, fork.attempt)?
        .ok_or("the fork has no restore source")?;
    assert!(restore.fork && restore.checkpoint == record.id);
    assert_eq!(restore.source_attempt, source.attempt);
    assert!(
        !restore_source(&store.connection, source.id, source.attempt)?
            .is_some_and(|restore| restore.fork)
    );
    assert_eq!(
        store
            .create_instance(new_instance(request, spec("fork")).fork(record.id))?
            .instance
            .id,
        fork.id
    );

    // A second fork does not wait for the first to start.
    let second = store
        .create_instance(new_instance(RequestId::new(), spec("second")).fork(record.id))?
        .instance;

    // An observer that read the record before the forks keeps their restores.
    let mut observed = stale;
    observed.state = State::Ready;
    store.observe_checkpoint(&observed, NOW)?;
    assert_eq!(
        store.find_checkpoint("parked")?.restores,
        vec![fork.attempt, second.attempt]
    );

    let removing = store.remove_checkpoint("parked", RequestId::new(), NOW)?;
    assert!(
        store
            .create_instance(new_instance(RequestId::new(), spec("late")).fork(removing.id))
            .is_err()
    );
    Ok(())
}

fn key_rows(store: &ControllerStore, sql: &str) -> capsid_database::Result<u64> {
    records::count(&store.connection, sql, [])
}

#[test]
fn test_a_checkpoint_key_is_made_for_its_capture_rewrapped_and_reaped_with_it() -> Result {
    let mut store = testing::store()?;
    let source = running(&mut store, "session")?;
    let created = store.create_checkpoint(
        &CreateRequest {
            request_id: RequestId::new(),
            instance: "session".into(),
            name: Some("parked".into()),
            keep_running: false,
            page_cache: None,
        },
        NOW,
    )?;

    // Without a keyring, the key is kept plain until one exists.
    let none = Keyring::default();
    let key = store.checkpoint_key(&none, source.attempt, created.id)?;
    assert_eq!(
        store
            .checkpoint_key(&none, source.attempt, created.id)?
            .expose(),
        key.expose()
    );
    assert!(
        store
            .checkpoint_key(&none, AttemptId::new(), created.id)
            .is_err()
    );
    let record = complete_capture(&mut store, created)?;
    assert!(
        store
            .checkpoint_key(&none, source.attempt, record.id)
            .is_err()
    );

    let fork = store
        .create_instance(new_instance(RequestId::new(), spec("fork")).fork(record.id))?
        .instance;
    assert_eq!(
        store
            .checkpoint_key(&none, fork.attempt, record.id)?
            .expose(),
        key.expose()
    );

    // A keyring seals it under the project's key, and a rotation moves it on.
    let root = SealingKey::random()?;
    store.create_keyring(&root, &NewSeal::File(&SealingKey::random()?), NOW)?;
    let keyring = Keyring::unsealed(root.clone());
    assert_eq!(store.keyring_status(&keyring)?.checkpoint_keys_to_rewrap, 1);
    assert!(store.rewrap_keyring(&root)? >= 1);
    assert_eq!(store.keyring_status(&keyring)?.checkpoint_keys_to_rewrap, 0);
    assert_eq!(
        key_rows(
            &store,
            "SELECT COUNT(*) FROM checkpoint_keys WHERE generation = 1"
        )?,
        1
    );
    assert!(
        store
            .checkpoint_key(&none, fork.attempt, record.id)
            .is_err()
    );
    assert_eq!(
        store
            .checkpoint_key(&keyring, fork.attempt, record.id)?
            .expose(),
        key.expose()
    );

    store.rotate_project_key(&root, record.project)?;
    while store.rewrap_keyring(&root)? > 0 {}
    assert_eq!(
        key_rows(
            &store,
            "SELECT COUNT(*) FROM checkpoint_keys WHERE generation = 2"
        )?,
        1
    );
    assert_eq!(key_rows(&store, "SELECT COUNT(*) FROM project_keys")?, 1);
    assert_eq!(
        store
            .checkpoint_key(&keyring, fork.attempt, record.id)?
            .expose(),
        key.expose()
    );

    let mut removed = store.remove_checkpoint("parked", RequestId::new(), NOW)?;
    removed.state = State::Deleted;
    store.observe_checkpoint(&removed, NOW)?;
    store.reap_removed(NOW)?;
    store.reap_removed(UnixMillis::from_ms(u64::MAX / 2))?;
    assert_eq!(key_rows(&store, "SELECT COUNT(*) FROM checkpoint_keys")?, 0);
    Ok(())
}

#[test]
fn test_a_fork_gets_its_own_copy_of_each_volume_that_its_restore_fills() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let volume = store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: "data".parse()?,
            size_mib: 64,
            uid: 0,
            gid: 0,
        })?,
        node,
        UnixMillis::now(),
    )?;
    store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
    let source = store
        .create_instance(NewInstance {
            placement: Placement::Worker(node),
            ..new_instance(
                RequestId::new(),
                InstanceSpec {
                    argv: vec!["/app/session".into()],
                    restart: Policy::UnlessStopped,
                    mounts: vec![VolumeMount {
                        volume: volume.id,
                        target: "/data".into(),
                        read_only: false,
                    }],
                    ..spec("session")
                },
            )
        })?
        .instance;
    store.observe_instance(
        source.id,
        source.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
            changes: 0,
        },
        UnixMillis::now(),
    )?;
    let mut record = store.create_checkpoint(
        &CreateRequest {
            request_id: RequestId::new(),
            instance: "session".into(),
            name: None,
            keep_running: true,
            page_cache: None,
        },
        NOW,
    )?;
    assert_eq!(record.volumes.len(), 1);
    assert_eq!(record.volumes[0].name.as_str(), "data");
    record.state = State::Captured;
    store.observe_checkpoint(&record, NOW)?;
    record.state = State::Ready;
    store.observe_checkpoint(&record, NOW)?;

    let request = RequestId::new();
    let fork_spec = InstanceSpec {
        name: "copy".parse()?,
        ..source.spec.clone()
    };
    let fork = |store: &mut ControllerStore| {
        store.create_instance(NewInstance {
            placement: Placement::Worker(node),
            ..new_instance(request, fork_spec.clone()).fork(record.id)
        })
    };
    let forked = fork(&mut store)?.instance;
    let copy = store.find_volume(forked.spec.mounts[0].volume)?;
    assert_eq!(copy.spec.name.as_str(), "copy-data");
    assert_eq!(copy.spec.size_mib, 64);
    assert_eq!(copy.worker, node);
    assert_eq!(copy.state, volume::State::Creating);
    assert_eq!(
        copy.source,
        Some(volume::Source::Checkpoint {
            id: record.id,
            mount: 0
        })
    );
    // A retry finds the fork it made, though its spec names the source's volume.
    assert_eq!(fork(&mut store)?.instance.id, forked.id);

    let restore = restore_source(&store.connection, forked.id, forked.attempt)?
        .ok_or("the fork has no restore source")?;
    assert_eq!(
        restore.fills,
        vec![Fill {
            volume: copy.id,
            attempt: copy.attempt,
            size_mib: 64,
        }]
    );

    // A second fork under a name whose copy is taken starts nothing.
    store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: "taken-data".parse()?,
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        node,
        UnixMillis::now(),
    )?;
    assert!(
        store
            .create_instance(NewInstance {
                placement: Placement::Worker(node),
                ..new_instance(
                    RequestId::new(),
                    InstanceSpec {
                        name: "taken".parse()?,
                        ..source.spec.clone()
                    }
                )
                .fork(record.id)
            })
            .is_err()
    );
    assert!(store.find_instance("taken").is_err());

    // Nor does one of a checkpoint that Capsid took for itself, and it says so
    // before it looks at the volumes.
    store.take_save(source.id, NodeId::new(), NOW)?;
    let save = store.find_instance(source.id)?.saves.next;
    let save = save.ok_or("no save was taken")?.checkpoint;
    let refused = store.create_instance(NewInstance {
        placement: Placement::Worker(node),
        ..new_instance(
            RequestId::new(),
            InstanceSpec {
                name: "saved".parse()?,
                ..source.spec.clone()
            },
        )
        .fork(save)
    });
    let error = refused.err().ok_or("a save was forked")?;
    assert!(
        error
            .to_string()
            .contains("only that sandbox resumes from it"),
        "{error}"
    );
    Ok(())
}

#[test]
fn test_a_replica_is_captured_only_while_it_keeps_running_and_never_restored() -> Result {
    let mut store = testing::store()?;
    let definition: workload::Spec = serde_json::from_value(serde_json::json!({
        "name":"database","kind":"service","image":"hello","egress":"none","replicas":1,
        "runtime":"firecracker"
    }))?;
    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(definition)?,
        UnixMillis::now(),
    )?;
    let replica = &workload.replicas[0];
    let instance = store
        .create_instance(new_instance(replica.run_request, spec("database-0")))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
            changes: 0,
        },
        UnixMillis::now(),
    )?;
    let capture = |keep_running| CreateRequest {
        request_id: RequestId::new(),
        instance: instance.id.to_string(),
        name: None,
        keep_running,
        page_cache: None,
    };
    assert!(store.create_checkpoint(&capture(true), NOW).is_err());

    store.observe_replica(
        workload.id,
        replica.id,
        &workload::State::Pending,
        workload::State::Bound {
            instance: instance.id,
        },
        UnixMillis::now(),
    )?;
    assert!(store.create_checkpoint(&capture(false), NOW).is_err());
    let mut record = store.create_checkpoint(&capture(true), NOW)?;
    assert_eq!(
        record.replica,
        Some(ReplicaOf {
            workload: workload.id,
            ordinal: replica.ordinal,
        })
    );
    record.state = State::Captured;
    store.observe_checkpoint(&record, NOW)?;
    record.state = State::Ready;
    store.observe_checkpoint(&record, NOW)?;
    assert!(
        store
            .restore_checkpoint(record.id, RequestId::new(), NOW)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_checkpoint_forks_beside_its_source_before_it_is_sealed() -> Result {
    let mut store = testing::store()?;
    let source = running(&mut store, "session")?;
    let mut record = store.create_checkpoint(
        &CreateRequest {
            request_id: RequestId::new(),
            instance: "session".into(),
            name: Some("parked".into()),
            keep_running: true,
            page_cache: None,
        },
        NOW,
    )?;
    record.state = State::Sealing;
    store.observe_checkpoint(&record, NOW)?;

    let copy = InstanceSpec {
        name: "copy".parse()?,
        ..source.spec.clone()
    };
    let fork = store.create_instance(new_instance(RequestId::new(), copy).fork(record.id))?;
    assert_eq!(fork.instance.worker, record.holder);
    assert!(check_forkable(&record, NodeId::new()).is_err());
    assert!(store.export_checkpoint("parked").is_err());
    assert!(
        store
            .restore_checkpoint("parked", RequestId::new(), NOW)
            .is_err()
    );

    let removed = store.remove_checkpoint("parked", RequestId::new(), NOW)?;
    assert_eq!(removed.state, State::Deleting);
    Ok(())
}

#[test]
fn test_a_failed_checkpoint_goes_with_its_instance_and_a_ready_one_keeps_it() -> Result {
    let mut store = testing::store()?;
    let instance = running(&mut store, "session")?;
    let capture = |store: &mut ControllerStore, state: State| -> Result<CheckpointId> {
        let mut record = store.create_checkpoint(
            &CreateRequest {
                request_id: RequestId::new(),
                instance: "session".into(),
                name: None,
                keep_running: true,
                page_cache: None,
            },
            NOW,
        )?;
        record.state = state;
        store.observe_checkpoint(&record, NOW)?;
        Ok(record.id)
    };
    let remove = |store: &mut ControllerStore| {
        store.request_operation(instance.id, RequestId::new(), OperationKind::Remove, NOW)
    };
    let failed = State::Failed {
        error: "no space".into(),
        source_running: true,
        busy: false,
    };
    let failed = capture(&mut store, failed)?;
    let ready = capture(&mut store, State::Ready)?;
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop, NOW)?;
    let stopped = ObservedState::Stopped { outcome: None };
    store.observe_instance(instance.id, instance.attempt, stopped, NOW)?;
    assert!(remove(&mut store).is_err());

    store.remove_checkpoint(ready, RequestId::new(), NOW)?;
    remove(&mut store)?;
    assert_eq!(store.find_checkpoint(failed)?.state, State::Deleting);
    Ok(())
}

#[test]
fn test_projects_below_fork_no_memory_with_a_secret_that_is_not_shared() -> Result {
    let mut store = testing::store()?;
    let key = testing::keyring(&mut store)?;
    let team = testing::project(&mut store, "team")?;
    store.set_scope(Scope::Project(team));
    store.put_secret(RequestId::new(), &key, "token", None, b"private", NOW)?;
    let mut bound = spec("session");
    bound
        .secrets
        .environment
        .insert("TOKEN".into(), "token".parse()?);
    testing::running_instance(&mut store, new_instance(RequestId::new(), bound))?;
    let capture = |instance: &str| CreateRequest {
        request_id: RequestId::new(),
        instance: instance.into(),
        name: Some(format!("{instance}-saved")),
        keep_running: false,
        page_cache: None,
    };
    let created = store.create_checkpoint(&capture("session"), NOW)?;
    let record = complete_capture(&mut store, created)?;
    assert!(store.share_checkpoint("session-saved", true).is_err());

    // The fork binds nothing, and its memory still has the value.
    testing::running_instance(
        &mut store,
        new_instance(RequestId::new(), spec("fork")).fork(record.id),
    )?;
    let created = store.create_checkpoint(&capture("fork"), NOW)?;
    complete_capture(&mut store, created)?;
    assert!(store.share_checkpoint("fork-saved", true).is_err());

    store.share_secret("token", true, NOW)?;
    store.share_checkpoint("fork-saved", true)?;
    assert!(store.share_secret("token", false, NOW).is_err());
    store.share_checkpoint("fork-saved", false)?;
    store.share_secret("token", false, NOW)?;
    Ok(())
}
