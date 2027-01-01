use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{OperationKind, RequestId, time::UnixMillis};
use capsid_protocol::secrets::SecretsRequest;
use capsid_store::testing::{keyring, new_instance, node, spec};

use super::*;

#[test]
fn test_only_the_current_running_attempt_reads_its_bound_secrets() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let unsealed = keyring(&mut store)?;
    store.put_secret(
        RequestId::new(),
        &unsealed,
        "token",
        None,
        b"value",
        UnixMillis::now(),
    )?;
    store.put_secret(
        RequestId::new(),
        &unsealed,
        "unbound",
        None,
        b"other",
        UnixMillis::now(),
    )?;
    let mut bound = spec("api");
    bound
        .secrets
        .files
        .insert("token".to_owned(), "token".parse()?);
    let instance = store
        .create_instance(new_instance(RequestId::new(), bound))?
        .instance;
    let call = GuestCall {
        instance: instance.id,
        attempt: instance.attempt,
        script: None,
        operation: GuestOperation::Secrets(SecretsRequest::default()),
    };
    let now = UnixMillis::now();

    let refused = execute(&state, &mut store, &Keyring::default(), node(), &call, now);
    assert!(matches!(refused, Err(error) if error.is_busy()));

    let GuestReply::Secrets(delivered) =
        execute(&state, &mut store, &unsealed, node(), &call, now)?
    else {
        unreachable!()
    };
    assert_eq!(delivered.values.keys().collect::<Vec<_>>(), vec!["token"]);
    assert_eq!(delivered.values["token"].value, b"value");

    let replaced = GuestCall {
        attempt: AttemptId::new(),
        ..call.clone()
    };
    assert!(execute(&state, &mut store, &unsealed, node(), &replaced, now).is_err());
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert!(execute(&state, &mut store, &unsealed, node(), &call, now).is_err());
    Ok(())
}
