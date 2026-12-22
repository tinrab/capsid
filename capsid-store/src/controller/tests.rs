use std::{
    env, fs,
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

use capsid_authority::{Authority, log_path};
use capsid_core::testing::Result;
use capsid_database::StoreError;
use capsid_host::StateRoot;
use capsid_model::{DesiredState, ObservedState, OperationKind, RequestId, time::UnixMillis};
use rusqlite::{Connection as Sqlite, backup::Backup};

use crate::{
    ControllerStore,
    testing::{new_instance, spec},
};

fn save_database(source: &Sqlite, path: &Path) -> Result {
    let mut destination = Sqlite::open(path)?;
    Backup::new(source, &mut destination)?.run_to_completion(
        256,
        Duration::from_millis(1),
        None,
    )?;
    Ok(())
}

fn restore_database(saved: &Path, path: &Path) -> Result {
    save_database(&Sqlite::open(saved)?, path)
}

#[test]
fn test_a_restored_old_database_replays_every_committed_change() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let saved = root.path().join("old.db");
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let create = RequestId::new();
    let created = store.create_instance(new_instance(create, spec("recovery")))?;
    save_database(&store.connection, &saved)?;
    let stop = RequestId::new();
    let stopped = store.request_operation(
        created.instance.id,
        stop,
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    store.observe_instance(
        created.instance.id,
        created.instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    let start = RequestId::new();
    let started = store.request_operation(
        created.instance.id,
        start,
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    drop(store);
    restore_database(&saved, &path)?;
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store.find_instance("recovery")?.desired,
        DesiredState::Running
    );
    assert_eq!(
        store
            .create_instance(new_instance(create, spec("recovery")))?
            .operation
            .id,
        created.operation.id
    );
    assert_eq!(
        store
            .request_operation(
                created.instance.id,
                stop,
                OperationKind::Stop,
                UnixMillis::now()
            )?
            .id,
        stopped.id
    );
    let replayed = store.request_operation(
        created.instance.id,
        start,
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    assert_eq!(replayed.id, started.id);
    assert_eq!(replayed.attempt, started.attempt);
    Ok(())
}

#[test]
fn test_missing_database_is_rebuilt_but_a_missing_log_is_not_replaced() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let created = store.create_instance(new_instance(RequestId::new(), spec("retained")))?;
    drop(store);
    fs::remove_file(&path)?;
    let store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.find_instance("retained")?.id, created.instance.id);
    drop(store);
    fs::remove_file(log_path(&path))?;
    assert!(matches!(
        Authority::isolated(&path),
        Err(StoreError::Authority(_))
    ));
    assert!(!log_path(&path).exists());
    Ok(())
}

#[test]
fn test_a_failed_apply_fences_reads_until_restart_replays_the_change() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    store.connection.execute_batch_unreplicated(
        "CREATE TRIGGER deny_apply BEFORE UPDATE ON raft_applied
         BEGIN SELECT RAISE(ABORT,'injected failure'); END;",
    )?;
    let request = RequestId::new();
    assert!(
        store
            .create_instance(new_instance(request, spec("accepted")))
            .is_err()
    );
    assert!(store.list_instances().is_err());
    drop(store);
    let raw = Sqlite::open(&path)?;
    raw.execute_batch("DROP TRIGGER deny_apply")?;
    drop(raw);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store
            .create_instance(new_instance(request, spec("accepted")))?
            .instance
            .id,
        store.find_instance("accepted")?.id
    );
    Ok(())
}

#[test]
fn test_second_owner_child() -> Result {
    let Some(path) = env::var_os("CAPSID_OWNER_TEST_PATH") else {
        return Ok(());
    };
    match Authority::isolated(Path::new(&path)) {
        Err(StoreError::Authority(_)) => Ok(()),
        Err(error) => Err(error.into()),
        Ok(_) => Err("a second process opened controller state".into()),
    }
}

#[test]
fn test_stores_share_one_authority_and_another_owner_is_refused() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut first = ControllerStore::open(&Authority::isolated(&path)?)?;
    let second = ControllerStore::open(&first.authority())?;
    assert!(matches!(
        Authority::isolated(&path),
        Err(StoreError::Authority(_))
    ));
    assert_eq!(first.authority_epoch(), second.authority_epoch());
    first.create_instance(new_instance(RequestId::new(), spec("shared")))?;
    assert_eq!(second.find_instance("shared")?.spec.name, "shared");
    let status = Command::new(env::current_exe()?)
        .args([
            "--exact",
            "controller::tests::test_second_owner_child",
            "--nocapture",
        ])
        .env("CAPSID_OWNER_TEST_PATH", &path)
        .stdout(Stdio::null())
        .status()?;
    assert!(status.success());
    Ok(())
}
