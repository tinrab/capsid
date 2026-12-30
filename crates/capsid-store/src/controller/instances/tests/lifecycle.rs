use capsid_core::Category;

use super::*;
use crate::testing::new_instance;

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
            changes: 0,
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
            changes: 0,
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
            changes: 0,
        },
        UnixMillis::now()
    )?);
    assert_eq!(
        store.find_operation(stop.id)?.state,
        OperationState::Complete
    );
    Ok(())
}
