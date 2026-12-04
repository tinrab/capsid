use std::{
    fs::{self, File},
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

use capsid_authority::*;
use capsid_database::StoreError;
use capsid_host::StateLayout;
use capsid_model::{DesiredState, ObservedState, OperationKind, RequestId};
use capsid_worker_journal::{WorkerJournal, check_controller_binding};
use rusqlite::{Connection as Sqlite, backup::Backup};

use crate::{
    ControllerStore, NewInstance,
    testing::{Result, spec},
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
fn test_another_roots_history_is_rejected_before_controller_open() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let mut worker = WorkerJournal::open(&root.path().worker_db())?;
    worker.bind_authority(&store.authority_epoch()?)?;
    drop(store);
    drop(worker);
    let other = root.path().join("other.db");
    drop(ControllerStore::open(&Authority::isolated(&other)?)?);
    fs::copy(log_path(&other), log_path(&path))?;
    assert!(matches!(
        check_controller_binding(root.path()),
        Err(StoreError::Authority(_))
    ));
    Ok(())
}

#[test]
fn test_an_empty_staged_worker_database_is_not_modified_by_binding_preflight() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().worker_db();
    File::create(&path)?;
    check_controller_binding(root.path())?;
    assert_eq!(fs::metadata(path)?.len(), 0);
    assert!(!root.path().controller_db().exists());
    Ok(())
}

#[test]
fn test_missing_worker_binding_is_not_treated_as_a_fresh_initialization() -> Result {
    for mutation in [
        "DELETE FROM controller_authority",
        "DROP TABLE controller_authority",
    ] {
        let root = tempfile::tempdir()?;
        let store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
        let mut worker = WorkerJournal::open(&root.path().worker_db())?;
        worker.bind_authority(&store.authority_epoch()?)?;
        worker.connection.execute_batch(mutation)?;
        drop(worker);
        assert!(matches!(
            check_controller_binding(root.path()),
            Err(StoreError::Authority(_))
        ));
    }
    Ok(())
}

#[test]
fn test_a_restored_old_database_replays_every_committed_change() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let saved = root.path().join("old.db");
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let create = RequestId::new();
    let created = store.create_instance(NewInstance::new(create, spec("recovery")))?;
    save_database(&store.connection, &saved)?;
    let stop = RequestId::new();
    let stopped = store.request_operation(created.instance.id, stop, OperationKind::Stop)?;
    store.observe_instance(
        created.instance.id,
        created.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let start = RequestId::new();
    let started = store.request_operation(created.instance.id, start, OperationKind::Start)?;
    drop(store);
    restore_database(&saved, &path)?;
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store.find_instance("recovery")?.desired,
        DesiredState::Running
    );
    assert_eq!(
        store
            .create_instance(NewInstance::new(create, spec("recovery")))?
            .operation
            .id,
        created.operation.id
    );
    assert_eq!(
        store
            .request_operation(created.instance.id, stop, OperationKind::Stop)?
            .id,
        stopped.id
    );
    let replayed = store.request_operation(created.instance.id, start, OperationKind::Start)?;
    assert_eq!(replayed.id, started.id);
    assert_eq!(replayed.attempt, started.attempt);
    Ok(())
}

#[test]
fn test_missing_database_is_rebuilt_but_a_missing_log_is_not_replaced() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let created = store.create_instance(NewInstance::new(RequestId::new(), spec("retained")))?;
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
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    store.connection.execute_batch_unreplicated(
        "CREATE TRIGGER deny_apply BEFORE UPDATE ON raft_applied
         BEGIN SELECT RAISE(ABORT,'injected failure'); END;",
    )?;
    let request = RequestId::new();
    assert!(
        store
            .create_instance(NewInstance::new(request, spec("accepted")))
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
            .create_instance(NewInstance::new(request, spec("accepted")))?
            .instance
            .id,
        store.find_instance("accepted")?.id
    );
    Ok(())
}

#[test]
fn test_second_owner_child() -> Result {
    let Some(path) = std::env::var_os("CAPSID_OWNER_TEST_PATH") else {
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
    let path = root.path().controller_db();
    let mut first = ControllerStore::open(&Authority::isolated(&path)?)?;
    let second = ControllerStore::open(&first.authority())?;
    assert!(matches!(
        Authority::isolated(&path),
        Err(StoreError::Authority(_))
    ));
    assert_eq!(first.authority_epoch()?, second.authority_epoch()?);
    first.create_instance(NewInstance::new(RequestId::new(), spec("shared")))?;
    assert_eq!(second.find_instance("shared")?.spec.name, "shared");
    let status = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "tests::authority::test_second_owner_child",
            "--nocapture",
        ])
        .env("CAPSID_OWNER_TEST_PATH", &path)
        .stdout(Stdio::null())
        .status()?;
    assert!(status.success());
    Ok(())
}
