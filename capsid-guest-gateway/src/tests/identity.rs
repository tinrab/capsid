use capsid_authority::Authority;
use capsid_host::{StateLayout, secret::Keyring};
use capsid_model::{OperationKind, RequestId, time::UnixMillis};
use capsid_protocol::identity::TokenRequest;
use capsid_store::{
    NewInstance,
    testing::{Result, keyring, spec},
};

use super::*;

const NOW: UnixMillis = UnixMillis::from_secs(1_700_000_000);

fn token_call(instance: &Instance) -> GuestCall {
    GuestCall {
        instance: instance.id,
        attempt: instance.attempt,
        operation: GuestOperation::Token(TokenRequest {
            audience: "sts.example".to_owned(),
            lifetime_secs: Some(60),
        }),
    }
}

#[test]
fn test_only_the_current_running_attempt_gets_credentials() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let sealed = Keyring::default();
    let unsealed = keyring(&mut store)?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec("api")))?
        .instance;
    let call = token_call(&instance);

    // Sealed, the controller cannot open its signing keys.
    let refused = execute(root.path(), &mut store, &sealed, None, &call, NOW);
    assert!(matches!(refused, Err(error) if error.category() == capsid_model::Category::Busy));

    store.maintain_identity(&unsealed.root()?, NOW)?;
    let GuestReply::Token(token) = execute(root.path(), &mut store, &unsealed, None, &call, NOW)?
    else {
        unreachable!()
    };
    assert_eq!(token.expires_at_ms, (NOW.as_secs() + 60) * 1000);

    let certificate = GuestCall {
        operation: GuestOperation::Certificate {
            lifetime_secs: None,
        },
        ..call.clone()
    };
    let GuestReply::Certificate(issued) =
        execute(root.path(), &mut store, &unsealed, None, &certificate, NOW)?
    else {
        unreachable!()
    };
    assert!(issued.spiffe_id.ends_with("/instance/api"));

    let replaced = GuestCall {
        attempt: AttemptId::new(),
        ..call.clone()
    };
    assert!(execute(root.path(), &mut store, &unsealed, None, &replaced, NOW).is_err());
    let elsewhere = Some(NodeId::new());
    assert!(execute(root.path(), &mut store, &unsealed, elsewhere, &call, NOW).is_err());

    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    assert!(execute(root.path(), &mut store, &unsealed, None, &call, NOW).is_err());
    Ok(())
}
