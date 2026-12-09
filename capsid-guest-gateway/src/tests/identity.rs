use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{OperationKind, RequestId, time::UnixMillis};
use capsid_protocol::identity::{CertificateRequest, TokenRequest};
use capsid_store::{
    NewInstance,
    testing::{keyring, spec},
};

use super::*;

const NOW: UnixMillis = UnixMillis::from_secs(1_700_000_000);

#[test]
fn test_only_the_current_running_attempt_gets_credentials() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let sealed = Keyring::default();
    let unsealed = keyring(&mut store)?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec("api")))?
        .instance;
    let call = GuestCall {
        instance: instance.id,
        attempt: instance.attempt,
        operation: GuestOperation::Token(TokenRequest {
            audience: "sts.example".to_owned(),
            lifetime_seconds: Some(60),
        }),
    };

    // Sealed, the controller cannot open its signing keys.
    let refused = execute(
        &StateRoot::new(root.path()),
        &mut store,
        &sealed,
        None,
        &call,
        NOW,
    );
    assert!(matches!(refused, Err(error) if error.is_busy()));

    store.maintain_identity(&unsealed.root()?, NOW)?;
    let GuestReply::Token(token) = execute(
        &StateRoot::new(root.path()),
        &mut store,
        &unsealed,
        None,
        &call,
        NOW,
    )?
    else {
        unreachable!()
    };
    assert_eq!(token.expires_at_ms, (NOW.as_secs() + 60) * 1000);

    let certificate = GuestCall {
        operation: GuestOperation::Certificate(CertificateRequest::default()),
        ..call.clone()
    };
    let GuestReply::Certificate(issued) = execute(
        &StateRoot::new(root.path()),
        &mut store,
        &unsealed,
        None,
        &certificate,
        NOW,
    )?
    else {
        unreachable!()
    };
    assert!(issued.spiffe_id.ends_with("/instance/api"));

    let replaced = GuestCall {
        attempt: AttemptId::new(),
        ..call.clone()
    };
    assert!(
        execute(
            &StateRoot::new(root.path()),
            &mut store,
            &unsealed,
            None,
            &replaced,
            NOW
        )
        .is_err()
    );
    let elsewhere = Some(NodeId::new());
    assert!(
        execute(
            &StateRoot::new(root.path()),
            &mut store,
            &unsealed,
            elsewhere,
            &call,
            NOW
        )
        .is_err()
    );

    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    assert!(
        execute(
            &StateRoot::new(root.path()),
            &mut store,
            &unsealed,
            None,
            &call,
            NOW
        )
        .is_err()
    );
    Ok(())
}
