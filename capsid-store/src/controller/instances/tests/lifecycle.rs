use capsid_core::Category;
use capsid_model::time::BootId;

use super::*;
use crate::testing::new_instance;

#[test]
fn test_known_exit_cannot_be_replaced_by_a_weaker_or_conflicting_observation() -> Result {
    let mut store = testing::store()?;
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec("known-exit")))?
        .instance;
    let known = ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(19)),
    };
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    assert!(store.observe_instance(
        instance.id,
        instance.attempt,
        known.clone(),
        UnixMillis::now()
    )?);
    assert!(!store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now()
    )?);
    assert!(!store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0))
        },
        UnixMillis::now()
    )?);
    assert_eq!(store.find_instance(instance.id)?.observed, known);
    Ok(())
}

#[test]
fn test_known_startup_failure_keeps_its_diagnostic_during_termination_recovery() -> Result {
    let mut store = testing::store()?;
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec("known-failure")))?
        .instance;
    let known = ObservedState::Failed {
        category: None,
        stage: StartupStage::Application,
        reason: "executable missing".into(),
    };
    store.observe_instance(
        instance.id,
        instance.attempt,
        known.clone(),
        UnixMillis::now(),
    )?;
    assert!(!store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now()
    )?);
    assert_eq!(store.find_instance(instance.id)?.observed, known);
    Ok(())
}

#[test]
fn test_automatic_completion_survives_reopen_and_name_reuse_without_reexecuting() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let request = RequestId::new();
    let mut input = spec("ephemeral");
    input.auto_remove = true;
    let created = store.create_instance(new_instance(request, input.clone()))?;
    let id = created.instance.id;
    let attempt = created.instance.attempt;
    let observed = ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(23)),
    };
    store.observe_instance(id, attempt, observed.clone(), UnixMillis::now())?;
    let mut app = RetainedLog::default();
    app.append(9, b"once\n")?;
    let mut serial = RetainedLog::default();
    serial.append(0, b"boot\n")?;
    assert!(store.begin_auto_remove(id, attempt, &app, &serial, UnixMillis::now())?);
    let pending = store.find_instance(id)?;
    assert_eq!(pending.desired, DesiredState::Absent);
    assert_eq!(pending.observed, ObservedState::Deleting);
    assert_eq!(
        store.find_operation(pending.operation)?.action,
        OperationKind::Remove
    );
    assert!(!store.begin_auto_remove(
        id,
        attempt,
        &Default::default(),
        &Default::default(),
        UnixMillis::now()
    )?);
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store
            .get_completion_log(id, LogStream::Application)?
            .ok_or("missing log")?
            .bytes,
        b"once\n"
    );
    assert_eq!(
        store
            .get_completion_log(id, LogStream::Serial)?
            .ok_or("missing serial")?
            .bytes,
        b"boot\n"
    );
    store.observe_instance(id, attempt, ObservedState::Removed, UnixMillis::now())?;
    let replacement = store
        .create_instance(new_instance(RequestId::new(), spec("ephemeral")))?
        .instance;
    assert_ne!(replacement.id, id);
    assert_eq!(
        store
            .create_instance(new_instance(request, input.clone()))?
            .instance
            .id,
        id
    );
    assert_eq!(
        store.find_attempt(id.to_string(), attempt)?.observed,
        observed
    );
    assert_eq!(
        store.find_operation(created.operation.id)?.state,
        OperationState::Complete
    );
    input.auto_remove = false;
    assert!(store.create_instance(new_instance(request, input)).is_err());
    Ok(())
}

#[test]
fn test_receipt_and_removal_intent_roll_back_together_when_the_transaction_fails() -> Result {
    let mut store = testing::store()?;
    let mut input = spec("atomic");
    input.auto_remove = true;
    let instance = store
        .create_instance(new_instance(RequestId::new(), input))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    store.connection.execute_batch_unreplicated(
        "CREATE TRIGGER deny_remove BEFORE INSERT ON operations WHEN
        json_extract(NEW.record,'$.action')='remove' BEGIN SELECT
        RAISE(ABORT,'injected removal failure'); END;",
    )?;
    assert!(
        store
            .begin_auto_remove(
                instance.id,
                instance.attempt,
                &Default::default(),
                &Default::default(),
                UnixMillis::now()
            )
            .is_err()
    );
    let retained = store.find_instance(instance.id)?;
    assert!(retained.completion.is_none());
    assert_eq!(retained.desired, DesiredState::Stopped);
    assert_eq!(
        store
            .connection
            .query_row("SELECT COUNT(*) FROM completion_logs", [], |row| row
                .get::<_, i64>(0))?,
        0
    );
    store
        .connection
        .execute_batch_unreplicated("DROP TRIGGER deny_remove")?;
    assert!(store.begin_auto_remove(
        instance.id,
        instance.attempt,
        &Default::default(),
        &Default::default(),
        UnixMillis::now()
    )?);
    Ok(())
}

#[test]
fn test_unknown_or_active_attempts_cannot_complete_and_auto_remove_policy_forbids_start() -> Result
{
    let mut store = testing::store()?;
    let mut input = spec("unknown");
    input.auto_remove = true;
    let instance = store
        .create_instance(new_instance(RequestId::new(), input))?
        .instance;
    assert!(!store.begin_auto_remove(
        instance.id,
        instance.attempt,
        &Default::default(),
        &Default::default(),
        UnixMillis::now()
    )?);
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Unknown {
            reason: "lost VMM".into(),
        },
        UnixMillis::now(),
    )?;
    assert!(!store.begin_auto_remove(
        instance.id,
        instance.attempt,
        &Default::default(),
        &Default::default(),
        UnixMillis::now()
    )?);
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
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
    assert!(!store.begin_auto_remove(
        instance.id,
        AttemptId::new(),
        &Default::default(),
        &Default::default(),
        UnixMillis::now()
    )?);
    let bad = RetainedLog {
        start: 0,
        end: 10,
        bytes: vec![1],
    };
    assert!(
        store
            .begin_auto_remove(
                instance.id,
                instance.attempt,
                &bad,
                &Default::default(),
                UnixMillis::now()
            )
            .is_err()
    );
    assert!(store.find_instance(instance.id)?.completion.is_none());
    Ok(())
}

#[test]
fn test_bounded_completion_eviction_preserves_offsets_and_actual_outcomes() -> Result {
    const FITTING: usize = 7;
    let mut store = testing::store()?;
    let small = testing::limited_project(&mut store, "small", vec![(Limit::LogMib, Some(1))])?;
    store.set_scope(Scope::Project(small.id));
    let mut first = None;
    let mut app = RetainedLog::default();
    app.append(0, &vec![240; LOG_CAPACITY + 4])?;
    for index in 0..=FITTING {
        let mut input = spec(format!("bounded-{index}"));
        input.auto_remove = true;
        let instance = store
            .create_instance(new_instance(RequestId::new(), input))?
            .instance;
        if first.is_none() {
            first = Some(instance.id);
        }
        store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Stopped {
                outcome: Some(capsid_protocol::ExitOutcome::Code(37)),
            },
            UnixMillis::now(),
        )?;
        assert!(store.begin_auto_remove(
            instance.id,
            instance.attempt,
            &app,
            &app,
            UnixMillis::now()
        )?);
        store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Removed,
            UnixMillis::now(),
        )?;
    }
    let (rows, bytes): (usize, usize) = store.connection.query_row(
        "SELECT COUNT(*), SUM(length(application) + length(serial)) FROM completion_logs",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(rows, FITTING);
    assert_eq!(bytes, 2 * LOG_CAPACITY * FITTING);
    let id = first.ok_or("missing first result")?;
    let evicted = store
        .get_completion_log(id, LogStream::Application)?
        .ok_or("missing completion")?;
    assert_eq!(evicted.bytes, [] as [u8; 0]);
    assert_eq!(evicted.end, u64::try_from(LOG_CAPACITY + 4)?);
    assert!(matches!(
        evicted.chunk(0),
        capsid_protocol::GuestResult::Logs {
            truncated: true,
            ..
        }
    ));
    assert!(matches!(
        store.list_attempts(id)?[0].observed,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(37))
        }
    ));
    Ok(())
}

#[test]
fn test_start_archives_outcomes_and_retry_never_changes_a_later_attempt() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let original = store
        .create_instance(new_instance(RequestId::new(), spec("restart")))?
        .instance;
    assert!(matches!(
        store.request_operation(original.id, RequestId::new(), OperationKind::Start, UnixMillis::now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    let first_result = ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(7)),
    };
    store.observe_instance(
        original.id,
        original.attempt,
        first_result.clone(),
        UnixMillis::now(),
    )?;
    let request = RequestId::new();
    let start = store.request_operation(
        original.id,
        request,
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    let second = store.find_instance("restart")?;
    assert_eq!(second.id, original.id);
    assert_eq!(second.spec, original.spec);
    assert_eq!(second.previous_attempt, Some(original.attempt));
    assert_ne!(second.attempt, original.attempt);
    assert_eq!(start.attempt, Some(second.attempt));
    assert!(!store.observe_instance(
        original.id,
        original.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: true,
            sidecars: Vec::new(),
        },
        UnixMillis::now()
    )?);
    assert_eq!(
        store.find_operation(start.id)?.state,
        OperationState::Pending
    );
    let second_result = ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(23)),
    };
    store.observe_instance(
        second.id,
        second.attempt,
        second_result.clone(),
        UnixMillis::now(),
    )?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let third_start = store.request_operation(
        original.id,
        RequestId::new(),
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    let third = store.find_instance("restart")?;
    let retry = store.request_operation(
        original.id,
        request,
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    assert_eq!(retry.id, start.id);
    assert_eq!(retry.attempt, Some(second.attempt));
    assert_eq!(retry.state, OperationState::Complete);
    assert_eq!(store.find_instance("restart")?.attempt, third.attempt);
    let history = store.list_attempts("restart")?;
    assert_eq!(history.len(), 3);
    assert_eq!(history[0].observed, first_result);
    assert_eq!(history[1].observed, second_result);
    assert_eq!(history[2].id, third.attempt);
    assert_eq!(
        store.find_operation(third_start.id)?.state,
        OperationState::Pending
    );
    assert!(store.find_attempt("restart", AttemptId::new()).is_err());
    assert!(matches!(
        store.request_operation(original.id, request, OperationKind::Stop, UnixMillis::now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    store.observe_instance(
        third.id,
        third.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    store.request_operation(
        third.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    store.observe_instance(
        third.id,
        third.attempt,
        ObservedState::Removed,
        UnixMillis::now(),
    )?;
    let replacement = store
        .create_instance(new_instance(RequestId::new(), spec("restart")))?
        .instance;
    assert!(matches!(
        store.request_operation(replacement.id, request, OperationKind::Start, UnixMillis::now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(
        store
            .request_operation(
                original.id,
                request,
                OperationKind::Start,
                UnixMillis::now()
            )?
            .attempt,
        Some(second.attempt)
    );
    Ok(())
}

#[test]
fn test_stop_intent_survives_reopen_and_stale_observations_cannot_resurrect_execution() -> Result {
    let dir = tempfile::tempdir()?;
    let path = StateRoot::new(dir.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec("hello")))?
        .instance;
    let request = RequestId::new();
    let stop =
        store.request_operation(instance.id, request, OperationKind::Stop, UnixMillis::now())?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.find_instance("hello")?.desired, DesiredState::Stopped);
    assert_eq!(
        store
            .request_operation(instance.id, request, OperationKind::Stop, UnixMillis::now())?
            .id,
        stop.id
    );
    assert!(!store.observe_instance(
        instance.id,
        AttemptId::new(),
        ObservedState::Running {
            readiness: None,
            application_ready: true,
            sidecars: Vec::new(),
        },
        UnixMillis::now()
    )?);
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    assert!(!store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: true,
            sidecars: Vec::new(),
        },
        UnixMillis::now()
    )?);
    assert_eq!(
        store.find_operation(stop.id)?.state,
        OperationState::Complete
    );
    Ok(())
}

#[test]
fn test_removal_preserves_request_tombstone_while_allowing_name_reuse() -> Result {
    let mut store = testing::store()?;
    let request = RequestId::new();
    let creation = store.create_instance(new_instance(request, spec("hello")))?;
    let old = creation.instance;
    store.observe_instance(
        old.id,
        old.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    let remove = store.request_operation(
        old.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    assert_eq!(
        store.find_instance("hello")?.observed,
        ObservedState::Deleting
    );
    store.observe_instance(
        old.id,
        old.attempt,
        ObservedState::Removed,
        UnixMillis::now(),
    )?;
    let new = store
        .create_instance(new_instance(RequestId::new(), spec("hello")))?
        .instance;
    assert_ne!(old.id, new.id);
    let retry = store.create_instance(new_instance(request, spec("hello")))?;
    assert_eq!(retry.instance.observed, ObservedState::Removed);
    assert_eq!(retry.operation.id, creation.operation.id);
    assert_eq!(
        store.find_operation(remove.id)?.state,
        OperationState::Complete
    );
    assert_eq!(store.list_instances()?.len(), 1);
    Ok(())
}

#[test]
fn test_worker_journal_is_independent_of_controller_lifetime() -> Result {
    let dir = tempfile::tempdir()?;
    let record = WorkerRecord {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        host_boot_id: BootId::new(),
        supervisor: None,
        observed: ObservedState::Pending {
            stage: StartupStage::Boot,
            reason: None,
        },
        cleanup: CleanupState::Pending,
    };
    let path = StateRoot::new(dir.path()).worker_db();
    WorkerJournal::open(&path)?.put_attempt(&record, UnixMillis::now())?;
    let journal = WorkerJournal::open(&path)?;
    assert_eq!(
        journal.get_attempt(record.attempt)?.map(|r| r.instance),
        Some(record.instance)
    );
    Ok(())
}

#[test]
fn test_repeated_stop_requests_all_complete_and_do_not_leave_creation_pending() -> Result {
    let mut store = testing::store()?;
    let creation = store.create_instance(new_instance(RequestId::new(), spec("hello")))?;
    let instance = creation.instance;
    let first = store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    let second = store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    assert_eq!(
        store.find_operation(first.id)?.state,
        OperationState::Complete
    );
    assert_eq!(
        store.find_operation(second.id)?.state,
        OperationState::Complete
    );
    assert!(matches!(
        store.find_operation(creation.operation.id)?.state,
        OperationState::Failed { .. }
    ));
    Ok(())
}
