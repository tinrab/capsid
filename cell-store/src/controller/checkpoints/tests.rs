use cell_host::StateLayout;
use cell_model::{Instance, InstanceSpec, restart::Policy};

use super::*;
use crate::{
    Authority, NewInstance,
    testing::{Result, spec},
};

fn running(store: &mut ControllerStore, name: &str) -> Result<Instance, StoreError> {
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
        },
    )?;
    store.find_instance(instance.id)
}

fn complete_capture(
    store: &mut ControllerStore,
    mut record: Checkpoint,
) -> Result<Checkpoint, StoreError> {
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
    let path = root.path().controller_db();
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
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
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
