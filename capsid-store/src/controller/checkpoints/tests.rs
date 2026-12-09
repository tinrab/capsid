use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{Instance, InstanceSpec, NodeId, restart::Policy};

use crate::{
    NewInstance, Placement,
    controller::checkpoints::*,
    testing::{self, spec},
};

fn running(store: &mut ControllerStore, name: &str) -> capsid_database::Result<Instance> {
    let spec = InstanceSpec {
        argv: vec!["/app/session".into()],
        restart: Policy::UnlessStopped,
        ..spec(name)
    };
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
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
        .create_instance(NewInstance::new(request, spec("fork")).fork(record.id))?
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
            .create_instance(NewInstance::new(request, spec("fork")).fork(record.id))?
            .instance
            .id,
        fork.id
    );

    // A second fork does not wait for the first to start.
    let second = store
        .create_instance(NewInstance::new(RequestId::new(), spec("second")).fork(record.id))?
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
            .create_instance(NewInstance::new(RequestId::new(), spec("late")).fork(removing.id))
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_fork_on_another_worker_requests_one_export_that_the_source_finishes() -> Result {
    let mut store = testing::store()?;
    let (holder, other) = (NodeId::new(), NodeId::new());
    let on = |node, name| NewInstance {
        placement: Placement::Worker(node),
        ..NewInstance::new(RequestId::new(), spec(name))
    };
    let source = store
        .create_instance(NewInstance {
            placement: Placement::Worker(holder),
            ..NewInstance::new(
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
    assert_eq!(store.find_checkpoint("parked")?.export, None);
    assert!(exports(&store)?.is_empty());

    store.create_instance(on(other, "away").fork(record.id))?;
    store.create_instance(on(other, "again").fork(record.id))?;
    assert_eq!(
        store.find_checkpoint("parked")?.export,
        Some(Export::Requested)
    );
    assert_eq!(exports(&store)?.len(), 1);

    store.finish_checkpoint_export(record.id)?;
    assert_eq!(store.find_checkpoint("parked")?.export, Some(Export::Ready));
    assert!(exports(&store)?.is_empty());
    assert!(store.finish_checkpoint_export(record.id).is_err());
    assert_eq!(
        store.export_checkpoint("parked")?.export,
        Some(Export::Ready)
    );
    Ok(())
}

#[test]
fn test_a_checkpoint_on_the_controller_host_is_never_exported() -> Result {
    let mut store = testing::store()?;
    running(&mut store, "local")?;
    let created = store.create_checkpoint(&CreateRequest {
        request_id: RequestId::new(),
        instance: "local".into(),
        name: Some("here".into()),
    })?;
    let record = complete_capture(&mut store, created)?;
    assert!(store.export_checkpoint("here").is_err());
    let away = NewInstance {
        placement: Placement::Worker(NodeId::new()),
        ..NewInstance::new(RequestId::new(), spec("away")).fork(record.id)
    };
    assert!(store.create_instance(away).is_err());
    assert_eq!(store.find_checkpoint("here")?.export, None);
    Ok(())
}
