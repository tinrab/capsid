use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{ObservedState, OperationKind, RequestId, time::UnixMillis};
use capsid_protocol::{ContentDigest, copy};

use crate::{
    ControllerStore,
    testing::{new_instance, spec},
};

#[test]
fn test_upload_bindings_survive_removal_and_reopen_and_keep_existing_receipts_at_capacity() -> Result
{
    let temporary = tempfile::tempdir()?;
    let path = StateRoot::new(temporary.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let original = store
        .create_instance(new_instance(RequestId::new(), spec("copy")))?
        .instance;
    let action = copy::Action::Upload {
        path: b"/data".to_vec(),
        identity: ContentDigest::of(b"a"),
        durable: true,
    };
    let first = RequestId::new();
    store.bind_copy(first, original.id, &action)?;
    for _ in 1..copy::MAX_HISTORY {
        store.bind_copy(RequestId::new(), original.id, &action)?;
    }
    assert!(
        store
            .bind_copy(RequestId::new(), original.id, &action)
            .is_err()
    );
    store.bind_copy(first, original.id, &action)?;
    let changed = copy::Action::Upload {
        path: b"/another".to_vec(),
        identity: ContentDigest::of(b"a"),
        durable: true,
    };
    assert!(store.bind_copy(first, original.id, &changed).is_err());
    let now = UnixMillis::now();
    store.observe_instance(
        original.id,
        original.attempt,
        ObservedState::Stopped { outcome: None },
        now,
    )?;
    store.request_operation(original.id, RequestId::new(), OperationKind::Remove, now)?;
    store.observe_instance(original.id, original.attempt, ObservedState::Removed, now)?;
    drop(store);
    let mut reopened = ControllerStore::open(&Authority::isolated(&path)?)?;
    let replacement = reopened
        .create_instance(new_instance(RequestId::new(), spec("copy")))?
        .instance;
    assert_ne!(replacement.id, original.id);
    assert!(reopened.bind_copy(first, replacement.id, &action).is_err());
    reopened.bind_copy(first, original.id, &action)?;
    reopened.bind_copy(RequestId::new(), replacement.id, &action)?;
    Ok(())
}
