use std::{
    io,
    num::NonZeroU64,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use capsid_authority::{Authority, Commits};
use capsid_core::testing::Result;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{OperationKind, RequestId, time::UnixMillis};
use capsid_protocol::secrets::{SecretValue, SecretValues, SecretsRequest};
use capsid_store::{
    NewInstance,
    testing::{keyring, spec},
};

use super::*;

#[test]
fn test_only_the_current_running_attempt_reads_its_bound_secrets() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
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
        .create_instance(NewInstance::new(RequestId::new(), bound))?
        .instance;
    let call = GuestCall {
        instance: instance.id,
        attempt: instance.attempt,
        operation: GuestOperation::Secrets(SecretsRequest::default()),
    };
    let now = UnixMillis::now();

    let refused = execute(
        &StateRoot::new(root.path()),
        &mut store,
        &Keyring::default(),
        None,
        &call,
        now,
    );
    assert!(matches!(refused, Err(error) if error.is_busy()));

    let GuestReply::Secrets(delivered) = execute(
        &StateRoot::new(root.path()),
        &mut store,
        &unsealed,
        None,
        &call,
        now,
    )?
    else {
        unreachable!()
    };
    assert_eq!(delivered.values.keys().collect::<Vec<_>>(), vec!["token"]);
    assert_eq!(delivered.values["token"].value, b"value");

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
            now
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
            now
        )
        .is_err()
    );
    Ok(())
}

fn waiting(wait_ms: u64) -> GuestCall {
    GuestCall {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        operation: GuestOperation::Secrets(SecretsRequest {
            known: Default::default(),
            wait_ms,
        }),
    }
}

fn delivered(stored: bool) -> GuestReply {
    let mut values = SecretValues::default();
    if stored {
        values.values.insert(
            "token".to_owned(),
            SecretValue {
                revision: NonZeroU64::MIN,
                value: b"value".to_vec(),
            },
        );
    }
    GuestReply::Secrets(values)
}

#[tokio::test]
async fn test_an_unchanged_secrets_call_waits_for_a_new_revision() -> Result {
    let commits = Arc::new(Commits::default());
    let stored = Arc::new(AtomicBool::new(false));
    let put = {
        let (commits, stored) = (Arc::clone(&commits), Arc::clone(&stored));
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            stored.store(true, Ordering::SeqCst);
            commits.secret_changed();
        })
    };
    let started = Instant::now();
    let reply = decide_waiting(&commits, &waiting(5_000), || {
        let stored = Arc::clone(&stored);
        async move { Ok::<_, io::Error>(delivered(stored.load(Ordering::SeqCst))) }
    })
    .await?;
    put.await.map_err(io::Error::other)?;
    assert!(matches!(reply, GuestReply::Secrets(values) if values.values.len() == 1));
    assert!(started.elapsed() < Duration::from_secs(2));

    let started = Instant::now();
    decide_waiting(&commits, &waiting(0), || async {
        Ok::<_, io::Error>(delivered(false))
    })
    .await?;
    assert!(started.elapsed() < Duration::from_millis(500));
    Ok(())
}
