use capsid_host::StateLayout;
use capsid_model::{
    InstanceSpec, ObservedState, OperationKind, RequestId, Resources, worker::CleanupState,
};
use capsid_store::{ControllerStore, NewInstance};


type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

#[test]
fn test_workload_completion_cannot_hide_previous_attempts_from_removal_and_restart_checks() -> Result
{
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("owned");
    let mut worker = capsid_worker::testing::worker(&root)?;
    let mut store =
        ControllerStore::open(&capsid_authority::Authority::isolated(&root.controller_db())?)?;
    let spec: InstanceSpec = serde_json::from_value(
        serde_json::json!({"name":"completed","image":format!("sha256:{}", "a".repeat(64)),"argv":["/app"],"environment":{},"resources":Resources::default()}),
    )?;
    let first = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    store.observe_instance(
        first.id,
        first.attempt,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
        },
    )?;
    store.request_operation(first.id, RequestId::new(), OperationKind::Start)?;
    let last = store.find_instance("completed")?;
    store.observe_instance(
        last.id,
        last.attempt,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
        },
    )?;
    for attempt in [first.attempt, last.attempt] {
        let directory = root.attempt(attempt);
        capsid_host::private_directory(&directory)?;
        fs::write(directory.join("retained"), "owned attempt")?;
        worker.journal.put(&WorkerRecord {
            instance: first.id,
            attempt,
            host_boot_id: worker.boot.clone(),
            supervisor: None,
            observed: ObservedState::Stopped { outcome: None },
            cleanup: CleanupState::TerminationConfirmed,
        })?;
    }
    store.capture_service_completion(
        last.id,
        last.attempt,
        &Default::default(),
        &Default::default(),
    )?;
    assert_eq!(store.list_attempts("completed")?.len(), 1);
    assert_eq!(store.list_execution_attempts(first.id)?.len(), 2);
    store.request_operation(last.id, RequestId::new(), OperationKind::Remove)?;
    worker.reconcile(&mut store)?;
    assert_eq!(
        store.find_instance(first.id)?.observed,
        ObservedState::Removed
    );
    for attempt in [first.attempt, last.attempt] {
        assert!(!root.attempt(attempt).exists());
        assert_eq!(
            worker
                .journal
                .get(attempt)?
                .ok_or("missing cleanup proof")?
                .cleanup,
            CleanupState::ResourcesRemoved
        );
    }
    crate::check_worker_history(&root)?;
    Ok(())
}
