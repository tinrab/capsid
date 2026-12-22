use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{OperationKind, RequestId, time::UnixMillis};
use capsid_protocol::identity::{CertificateRequest, TokenRequest};
use capsid_store::testing::{keyring, new_instance, node, spec};

use super::*;

const NOW: UnixMillis = UnixMillis::from_secs(1_700_000_000);

#[test]
fn test_only_the_current_running_attempt_gets_credentials() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let sealed = Keyring::default();
    let unsealed = keyring(&mut store)?;
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec("api")))?
        .instance;
    let call = GuestCall {
        instance: instance.id,
        attempt: instance.attempt,
        script: None,
        operation: GuestOperation::Token(TokenRequest {
            audience: "sts.example".to_owned(),
            lifetime_seconds: Some(60),
        }),
    };

    // Sealed, the controller cannot open its signing keys.
    let refused = execute(&state, &mut store, &sealed, node(), &call, NOW);
    assert!(matches!(refused, Err(error) if error.is_busy()));

    store.maintain_identity(&unsealed.root()?, NOW)?;
    let GuestReply::Token(token) = execute(&state, &mut store, &unsealed, node(), &call, NOW)?
    else {
        unreachable!()
    };
    assert_eq!(token.expires_at_ms, (NOW.as_secs() + 60) * 1000);

    let certificate = GuestCall {
        operation: GuestOperation::Certificate(CertificateRequest::default()),
        ..call.clone()
    };
    let GuestReply::Certificate(issued) =
        execute(&state, &mut store, &unsealed, node(), &certificate, NOW)?
    else {
        unreachable!()
    };
    assert!(issued.spiffe_id.ends_with("/instance/api"));

    let replaced = GuestCall {
        attempt: AttemptId::new(),
        ..call.clone()
    };
    assert!(execute(&state, &mut store, &unsealed, node(), &replaced, NOW).is_err());
    let elsewhere = NodeId::new();
    assert!(execute(&state, &mut store, &unsealed, elsewhere, &call, NOW).is_err());

    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert!(execute(&state, &mut store, &unsealed, node(), &call, NOW).is_err());
    Ok(())
}
