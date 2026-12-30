use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{
    CheckpointId, Instance, ObservedState, RequestId,
    checkpoint::{CreateRequest, State},
    time::UnixMillis,
};
use capsid_store::testing::{keyring, new_instance, node, spec};

use super::*;

fn ask(instance: &Instance, checkpoint: CheckpointId) -> GuestCall {
    GuestCall {
        instance: instance.id,
        attempt: instance.attempt,
        script: None,
        operation: GuestOperation::CheckpointKey(checkpoint),
    }
}

fn key(reply: GuestReply) -> Vec<u8> {
    let GuestReply::Key(key) = reply else {
        unreachable!()
    };
    key
}

fn running(store: &mut ControllerStore, instance: InstanceId, attempt: AttemptId) -> Result {
    store.observe_instance(
        instance,
        attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
            changes: 0,
        },
        UnixMillis::now(),
    )?;
    Ok(())
}

#[test]
fn test_only_the_capturing_and_restoring_attempts_get_a_checkpoint_key() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let unsealed = keyring(&mut store)?;
    let source = store
        .create_instance(new_instance(RequestId::new(), spec("session")))?
        .instance;
    running(&mut store, source.id, source.attempt)?;
    let mut record = store.create_checkpoint(
        &CreateRequest {
            request_id: RequestId::new(),
            instance: "session".into(),
            name: None,
            keep_running: false,
            page_cache: None,
        },
        UnixMillis::from_ms(1),
    )?;
    let now = UnixMillis::now();
    let capture = ask(&source, record.id);

    let sealed = execute(
        &state,
        &mut store,
        &Keyring::default(),
        node(),
        &capture,
        now,
    );
    assert!(matches!(sealed, Err(error) if error.is_busy()));
    let made = key(execute(
        &state,
        &mut store,
        &unsealed,
        node(),
        &capture,
        now,
    )?);
    assert_eq!(made.len(), 32);
    assert!(execute(&state, &mut store, &unsealed, NodeId::new(), &capture, now).is_err());
    let other = GuestCall {
        attempt: AttemptId::new(),
        ..capture.clone()
    };
    assert!(execute(&state, &mut store, &unsealed, node(), &other, now).is_err());

    record.state = State::Captured;
    store.observe_checkpoint(&record, UnixMillis::from_ms(1))?;
    store.observe_instance(
        source.id,
        source.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    record.state = State::Ready;
    store.observe_checkpoint(&record, UnixMillis::from_ms(1))?;
    assert!(execute(&state, &mut store, &unsealed, node(), &capture, now).is_err());

    let fork = store
        .create_instance(new_instance(RequestId::new(), spec("fork")).fork(record.id))?
        .instance;
    let restore = ask(&fork, record.id);
    assert_eq!(
        key(execute(
            &state,
            &mut store,
            &unsealed,
            node(),
            &restore,
            now
        )?),
        made
    );
    let unrelated = store
        .create_instance(new_instance(RequestId::new(), spec("unrelated")))?
        .instance;
    assert!(
        execute(
            &state,
            &mut store,
            &unsealed,
            node(),
            &ask(&unrelated, record.id),
            now
        )
        .is_err()
    );
    Ok(())
}
