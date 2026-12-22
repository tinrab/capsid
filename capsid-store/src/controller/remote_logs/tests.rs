use std::{fs, num::NonZeroU64};

use capsid_authority::Authority;
use capsid_core::{testing::Result, units::MIB};
use capsid_host::StateRoot;
use capsid_model::{
    Instance, NodeId, ObservedState, OperationKind, ProjectId, RequestId,
    execution::Observation,
    logs::{LOG_CAPACITY, LogStream},
    project::Limit,
    time::{BootId, UnixMillis},
    worker::{CleanupState, WorkerRecord},
};

use crate::{
    controller::remote_logs::*,
    scope::Scope,
    testing::{self, limited_project, new_instance, small_spec},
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
            host_boot_id: BootId::new(),
            supervisor: None,
            observed: instance.observed.clone(),
            cleanup: CleanupState::Pending,
        }),
        held: None,
        completion: Some(completion("old-output")?),
    };
    store.worker_observation(node, &observed, UnixMillis::from_ms(1))?;
    assert!(!store.completion_ready(&first)?);
    assert!(
        store
            .get_remote_completion_log(first.id, first.attempt, LogStream::Application)?
            .is_none()
    );
    observed.sequence = NonZeroU64::new(2).ok_or("zero")?;
    observed.ownership.as_mut().ok_or("no owner")?.cleanup = CleanupState::TerminationConfirmed;
    store.worker_observation(node, &observed, UnixMillis::from_ms(1))?;
    assert!(store.completion_ready(&first)?);
    store.worker_observation(node, &observed, UnixMillis::from_ms(1))?;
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
    store.request_operation(
        first.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    store.request_operation(
        first.id,
        RequestId::new(),
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    let next = store.find_instance("remote")?;
    assert_ne!(next.attempt, first.attempt);
    assert!(!store.completion_ready(&next)?);
    store.retain_remote_completion(first.id, next.attempt, &completion("new-output")?)?;
    observed.sequence = NonZeroU64::new(3).ok_or("zero")?;
    observed.completion = Some(completion("stale-output")?);
    store.worker_observation(node, &observed, UnixMillis::from_ms(1))?;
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
        UnixMillis::now(),
    )?;
    store.request_operation(
        first.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    store.observe_instance(
        first.id,
        next.attempt,
        ObservedState::Removed,
        UnixMillis::now(),
    )?;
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
    assert!(
        store
            .get_remote_completion_log(first.id, first.attempt, LogStream::Application)?
            .is_some()
    );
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

#[test]
fn test_a_project_loses_only_its_own_oldest_logs() -> Result {
    let mut store = testing::store()?;
    let small = limited_project(&mut store, "small", vec![(Limit::LogMib, Some(1))])?.id;
    let start = |store: &mut ControllerStore, project, name: &str| -> Result<Instance> {
        store.set_scope(Scope::Project(project));
        let new = new_instance(RequestId::new(), small_spec(name)).on(NodeId::new());
        Ok(store.create_instance(new)?.instance)
    };
    let other = start(&mut store, ProjectId::DEFAULT, "other")?;
    let busy = start(&mut store, small, "busy")?;
    let mut output = completion("x")?;
    store.retain_remote_completion(other.id, other.attempt, &output)?;
    store.retain_remote_completion(busy.id, busy.attempt, &output)?;

    let text = vec![b'x'; LOG_CAPACITY];
    output.application = RetainedLog::default();
    output.application.append(0, &text)?;
    let attempts: Vec<_> = (0..20).map(|_| AttemptId::new()).collect();
    for attempt in &attempts {
        store.retain_remote_completion(busy.id, *attempt, &output)?;
    }
    let kept = |instance, attempt| -> Result<bool> {
        Ok(store
            .get_remote_completion_log(instance, attempt, LogStream::Application)?
            .is_some())
    };
    assert!(kept(other.id, other.attempt)?);
    assert!(!kept(busy.id, busy.attempt)?);
    assert!(!kept(busy.id, attempts[0])? && kept(busy.id, attempts[19])?);
    let held = kept_logs::held_bytes(&store.connection, Scope::Subtree(small))?;
    assert!(held <= MIB && held > MIB / 2, "{held}");
    Ok(())
}
