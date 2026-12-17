use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_database::records;
use capsid_host::{
    StateRoot,
    secret::{Keyring, SealingKey},
};
use capsid_model::{Instance, InstanceSpec, NodeId, restart::Policy, time::UnixMillis};

use crate::{
    NewInstance, NewSeal, Placement,
    controller::checkpoints::*,
    testing::{self, new_instance, spec},
};

fn running(store: &mut ControllerStore, name: &str) -> capsid_database::Result<Instance> {
    let spec = InstanceSpec {
        argv: vec!["/app/session".into()],
        restart: Policy::UnlessStopped,
        ..spec(name)
    };
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
    )?;
    store.find_instance(instance.id)
}

fn complete_capture(
    store: &mut ControllerStore,
    mut record: Checkpoint,
) -> capsid_database::Result<Checkpoint> {
    // This unit covers accepted lifecycle transactions. Native probes supply
    // the independent file and VMM evidence used by the runtime observer.
    record.state = State::Captured;
    store.observe_checkpoint(&record)?;
    store.observe_instance(
        record.instance,
        record.source_attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    record.state = State::Ready;
    store.observe_checkpoint(&record)?;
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
    };
    let first = store.create_checkpoint(&create)?;
    assert_eq!(store.create_checkpoint(&create)?.id, first.id);
    assert!(
        store
            .request_operation(instance.id, RequestId::new(), OperationKind::Start)
            .is_err()
    );
    let first = complete_capture(&mut store, first)?;
    let remove = RequestId::new();
    let mut removed = store.remove_checkpoint("parked", remove)?;
    removed.state = State::Deleted;
    store.observe_checkpoint(&removed)?;
    store.request_operation(instance.id, RequestId::new(), OperationKind::Start)?;
    let current = store.find_instance("session")?;
    store.observe_instance(
        current.id,
        current.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
    )?;
    let second = store.create_checkpoint(&CreateRequest {
        request_id: RequestId::new(),
        ..create.clone()
    })?;
    assert_ne!(second.id, first.id);
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.create_checkpoint(&create)?.id, first.id);
    assert_eq!(store.remove_checkpoint("parked", remove)?.id, first.id);
    assert_eq!(store.find_checkpoint("parked")?.id, second.id);
    assert!(
        store
            .restore_checkpoint("parked", create.request_id)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_restore_replay_allocates_once_and_failure_suppresses_cold_retry() -> Result {
    let mut store = testing::store()?;
    let instance = running(&mut store, "session")?;
    let created = store.create_checkpoint(&CreateRequest {
        request_id: RequestId::new(),
        instance: "session".into(),
        name: Some("parked".into()),
    })?;
    assert_eq!(
        store.find_instance("session")?.desired,
        DesiredState::Stopped
    );
    assert!(matches!(
        store.find_instance("session")?.restart.phase,
        Phase::Suspended
    ));
    complete_capture(&mut store, created)?;
    let request = RequestId::new();
    let mut record = store.restore_checkpoint("parked", request)?;
    let attempt = store.find_instance("session")?.attempt;
    store.restore_checkpoint("parked", request)?;
    assert_eq!(store.find_instance("session")?.attempt, attempt);
    assert_ne!(attempt, instance.attempt);
    record.state = State::Ready;
    record.last_error = Some("restore input became unavailable".into());
    store.observe_checkpoint(&record)?;
    let current = store.find_instance("session")?;
    assert_eq!(current.desired, DesiredState::Stopped);
    assert!(matches!(current.restart.phase, Phase::Suspended));
    assert!(matches!(
        store
            .get_operation_for_request(request, instance.id, OperationKind::Start)?
            .map(|operation| operation.state),
        Some(OperationState::Failed { .. })
    ));
    store.restore_checkpoint("parked", request)?;
    assert_eq!(store.find_instance("session")?.attempt, attempt);
    Ok(())
}

#[test]
fn test_a_fork_is_a_new_instance_whose_first_attempt_restores_the_checkpoint() -> Result {
    let mut store = testing::store()?;
    let source = running(&mut store, "session")?;
    let created = store.create_checkpoint(&CreateRequest {
        request_id: RequestId::new(),
        instance: "session".into(),
        name: Some("parked".into()),
    })?;
    let stale = created.clone();
    let record = complete_capture(&mut store, created)?;
    let request = RequestId::new();
    let fork = store
        .create_instance(new_instance(request, spec("fork")).fork(record.id))?
        .instance;
    assert_ne!(fork.id, source.id);
    let restore = store
        .checkpoint_restore(fork.id, fork.attempt)?
        .ok_or("the fork has no restore source")?;
    assert!(restore.fork && restore.checkpoint == record.id);
    assert_eq!(restore.source_attempt, source.attempt);
    assert!(
        !store
            .checkpoint_restore(source.id, source.attempt)?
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
    store.observe_checkpoint(&observed)?;
    assert_eq!(
        store.find_checkpoint("parked")?.restores,
        vec![fork.attempt, second.attempt]
    );

    let removing = store.remove_checkpoint("parked", RequestId::new())?;
    assert!(
        store
            .create_instance(new_instance(RequestId::new(), spec("late")).fork(removing.id))
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_fork_on_another_worker_reads_from_the_holder_and_an_export_is_the_operators() -> Result {
    let mut store = testing::store()?;
    let (holder, other) = (NodeId::new(), NodeId::new());
    let on = |node, name| NewInstance {
        placement: Placement::Worker(node),
        ..new_instance(RequestId::new(), spec(name))
    };
    let source = store
        .create_instance(NewInstance {
            placement: Placement::Worker(holder),
            ..new_instance(
                RequestId::new(),
                InstanceSpec {
                    argv: vec!["/app/session".into()],
                    restart: Policy::UnlessStopped,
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
        },
    )?;
    let created = store.create_checkpoint(&CreateRequest {
        request_id: RequestId::new(),
        instance: "session".into(),
        name: Some("parked".into()),
    })?;
    let record = complete_capture(&mut store, created)?;
    let exports = |store: &ControllerStore| -> Result<Vec<Checkpoint>> {
        let tx = store.connection.snapshot()?;
        Ok(worker_work(&tx, source.id)?)
    };

    store.create_instance(on(holder, "beside").fork(record.id))?;
    assert_eq!(store.checkpoint_routes(holder)?, []);

    store.create_instance(on(other, "away").fork(record.id))?;
    store.create_instance(on(other, "again").fork(record.id))?;
    assert_eq!(store.find_checkpoint("parked")?.export, None);
    assert_eq!(exports(&store)?, []);
    let route = CheckpointRoute {
        checkpoint: record.id,
        holder,
        readers: vec![other],
    };
    assert_eq!(store.checkpoint_routes(holder)?, vec![route.clone()]);
    assert_eq!(store.checkpoint_routes(other)?, [route]);
    assert_eq!(store.checkpoint_routes(NodeId::new())?, []);

    assert_eq!(
        store.export_checkpoint("parked")?.export,
        Some(Export::Requested)
    );
    assert_eq!(exports(&store)?.len(), 1);
    store.finish_checkpoint_export(record.id)?;
    assert_eq!(store.find_checkpoint("parked")?.export, Some(Export::Ready));
    assert_eq!(exports(&store)?, []);
    assert!(store.finish_checkpoint_export(record.id).is_err());
    assert_eq!(
        store.export_checkpoint("parked")?.export,
        Some(Export::Ready)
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
    let created = store.create_checkpoint(&CreateRequest {
        request_id: RequestId::new(),
        instance: "session".into(),
        name: Some("parked".into()),
    })?;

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
    store.create_keyring(
        &root,
        &NewSeal::File(&SealingKey::random()?),
        UnixMillis::from_ms(1),
    )?;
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

    let mut removed = store.remove_checkpoint("parked", RequestId::new())?;
    removed.state = State::Deleted;
    store.observe_checkpoint(&removed)?;
    store.reap_removed(UnixMillis::from_ms(1))?;
    store.reap_removed(UnixMillis::from_ms(u64::MAX / 2))?;
    assert_eq!(key_rows(&store, "SELECT COUNT(*) FROM checkpoint_keys")?, 0);
    Ok(())
}
