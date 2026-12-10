use crate::testing::new_instance;
use std::{fs, num::NonZeroU64};

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    NodeId, ObservedState, OperationKind, RequestId,
    execution::Observation,
    logs::{COMPLETION_RETENTION, LogStream},
    worker::{CleanupState, WorkerRecord},
};

use crate::{
    controller::remote_logs::*,
    testing::{self, small_spec},
};

fn completion(text: &str) -> Result<Completion> {
    let mut application = RetainedLog::default();
    application.append(0, text.as_bytes())?;
    Ok(Completion {
        application,
        serial: Default::default(),
    })
}

#[test]
fn test_terminal_receipts_retain_logs_before_retry_and_old_observations_cannot_replace_new_output()
-> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let node = NodeId::new();
    let first = store
        .create_instance(new_instance(RequestId::new(), small_spec("remote")).on(node))?
        .instance;
    let command = store.worker_command(node, None)?.ok_or("no command")?;
    let receipt = command.receipt()?;
    store.worker_command(node, Some(&receipt))?;
    let mut instance = first.clone();
    instance.observed = ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(7)),
    };
    let mut observed = Observation {
        checkpoints: Vec::new(),
        lease: None,
        management: Vec::new(),
        collected: Vec::new(),
        sequence: NonZeroU64::new(1).ok_or("zero")?,
        command_sequence: command.sequence,
        instance: instance.clone(),
        ownership: Some(WorkerRecord {
            instance: first.id,
            attempt: first.attempt,
            host_boot_id: "test".into(),
            supervisor: None,
            observed: instance.observed.clone(),
            cleanup: CleanupState::Pending,
        }),
        completion: Some(completion("old-output")?),
    };
    store.worker_observation(node, &observed)?;
    assert!(!store.completion_ready(&first)?);
    assert!(
        store
            .get_remote_completion_log(first.id, first.attempt, LogStream::Application)?
            .is_none()
    );
    observed.sequence = NonZeroU64::new(2).ok_or("zero")?;
    observed.ownership.as_mut().ok_or("no owner")?.cleanup = CleanupState::TerminationConfirmed;
    store.worker_observation(node, &observed)?;
    assert!(store.completion_ready(&first)?);
    store.worker_observation(node, &observed)?;
    let record: String = store.connection.query_row(
        "SELECT record FROM execution_assignments WHERE instance = ?1",
        [first.id],
        |r| r.get(0),
    )?;
    let record: serde_json::Value = serde_json::from_str(&record)?;
    assert_eq!(
        record["observation"]["observation"]["completion"]["application"]["bytes"],
        serde_json::json!("")
    );
    assert_eq!(
        store
            .get_remote_completion_log(first.id, first.attempt, LogStream::Application)?
            .ok_or("no old log")?
            .bytes,
        b"old-output"
    );
    store.request_operation(first.id, RequestId::new(), OperationKind::Stop)?;
    store.request_operation(first.id, RequestId::new(), OperationKind::Start)?;
    let next = store.find_instance("remote")?;
    assert_ne!(next.attempt, first.attempt);
    assert!(!store.completion_ready(&next)?);
    store.retain_remote_completion(first.id, next.attempt, &completion("new-output")?)?;
    observed.sequence = NonZeroU64::new(3).ok_or("zero")?;
    observed.completion = Some(completion("stale-output")?);
    store.worker_observation(node, &observed)?;
    assert_eq!(
        store
            .get_remote_completion_log(first.id, first.attempt, LogStream::Application)?
            .ok_or("old missing")?
            .bytes,
        b"old-output"
    );
    assert_eq!(
        store
            .get_remote_completion_log(first.id, next.attempt, LogStream::Application)?
            .ok_or("new missing")?
            .bytes,
        b"new-output"
    );
    store.observe_instance(
        first.id,
        next.attempt,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
        },
    )?;
    store.request_operation(first.id, RequestId::new(), OperationKind::Remove)?;
    store.observe_instance(first.id, next.attempt, ObservedState::Removed)?;
    assert!(
        store
            .find_attempt(first.id.to_string(), first.attempt)
            .is_err()
    );
    assert_eq!(
        store
            .get_remote_completion_log(first.id, first.attempt, LogStream::Application)?
            .ok_or("removal lost retained output")?
            .bytes,
        b"old-output"
    );
    drop(store);
    fs::remove_file(&path)?;
    let store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store
            .get_remote_completion_log(first.id, first.attempt, LogStream::Application)?
            .ok_or("recovery lost logs")?
            .bytes,
        b"old-output"
    );
    Ok(())
}

#[test]
fn test_tails_are_bounded_idempotent_and_isolated_by_instance_and_attempt() -> Result {
    let mut store = testing::store()?;
    let first = store
        .create_instance(new_instance(RequestId::new(), small_spec("one")).on(NodeId::new()))?
        .instance;
    let other = store
        .create_instance(new_instance(RequestId::new(), small_spec("two")).on(NodeId::new()))?
        .instance;
    let output = completion("retained")?;
    store.retain_remote_completion(first.id, first.attempt, &output)?;
    store.retain_remote_completion(first.id, first.attempt, &output)?;
    assert!(
        store
            .get_remote_completion_log(other.id, first.attempt, LogStream::Application)?
            .is_none()
    );
    for _ in 0..COMPLETION_RETENTION {
        store.retain_remote_completion(other.id, AttemptId::new(), &output)?;
    }
    assert!(
        store
            .get_remote_completion_log(first.id, first.attempt, LogStream::Application)?
            .is_none()
    );
    let count: usize =
        store
            .connection
            .query_row("SELECT COUNT(*) FROM remote_attempt_logs", [], |r| r.get(0))?;
    assert_eq!(count, COMPLETION_RETENTION);
    let invalid = Completion {
        application: RetainedLog {
            start: 1,
            end: 0,
            bytes: vec![],
        },
        serial: Default::default(),
    };
    assert!(
        store
            .retain_remote_completion(first.id, first.attempt, &invalid)
            .is_err()
    );
    Ok(())
}
