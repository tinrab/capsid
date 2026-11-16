use std::{
    error::Error,
    fs::File,
    mem,
    os::unix::process::ExitStatusExt,
    process::{Command, Stdio},
    thread,
    time::Instant,
};

use rusqlite::backup::Backup;

use super::*;
use crate::{
    domain::{
        DesiredState, InstanceSpec, ObservedState, OperationKind, RequestId, Resources, Runtime,
    },
    host::StateLayout,
    store::{ControllerStore, NewInstance, WorkerJournal, check_controller_binding, schema},
};

type Result = std::result::Result<(), Box<dyn Error>>;

fn spec(name: &str) -> InstanceSpec {
    InstanceSpec {
        isolation: Default::default(),
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: None,
        secret_environment: Default::default(),
        ledgers: Default::default(),
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        name: name.to_owned(),
        image: "image".to_owned(),
        argv: vec!["/app/hello".to_owned()],
        environment: Default::default(),
        process: Default::default(),
        resources: Resources::default(),
    }
}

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
fn test_worker_binding_is_repeatable_and_cannot_switch_controller_epochs() -> Result {
    let root = tempfile::tempdir()?;
    let first = ControllerStore::open(&root.path().join("first.db"))?;
    let second = ControllerStore::open(&root.path().join("second.db"))?;
    let path = root.path().worker_db();
    let mut worker = WorkerJournal::open(&path)?;
    worker.bind_authority(&first.authority_epoch()?)?;
    worker.bind_authority(&first.authority_epoch()?)?;
    assert!(matches!(
        worker.bind_authority(&second.authority_epoch()?),
        Err(StoreError::Authority(_))
    ));
    assert_eq!(
        crate::store::worker::authority(&worker.connection)?,
        Some(first.authority_epoch()?)
    );
    Ok(())
}

#[test]
fn test_another_roots_history_is_rejected_before_controller_open() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let store = ControllerStore::open(&path)?;
    let mut worker = WorkerJournal::open(&root.path().worker_db())?;
    worker.bind_authority(&store.authority_epoch()?)?;
    drop(store);
    drop(worker);
    let other = root.path().join("other.db");
    drop(ControllerStore::open(&other)?);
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
        let store = ControllerStore::open(&root.path().controller_db())?;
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
    let mut store = ControllerStore::open(&path)?;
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
    let mut store = ControllerStore::open(&path)?;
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
    let mut store = ControllerStore::open(&path)?;
    let created = store.create_instance(NewInstance::new(RequestId::new(), spec("retained")))?;
    drop(store);
    fs::remove_file(&path)?;
    let store = ControllerStore::open(&path)?;
    assert_eq!(store.find_instance("retained")?.id, created.instance.id);
    drop(store);
    fs::remove_file(log_path(&path))?;
    assert!(matches!(
        ControllerStore::open(&path),
        Err(StoreError::Authority(_))
    ));
    assert!(!log_path(&path).exists());
    Ok(())
}

#[test]
fn test_another_controllers_log_is_rejected() -> Result {
    let root = tempfile::tempdir()?;
    let first = root.path().join("first.db");
    let second = root.path().join("second.db");
    drop(ControllerStore::open(&first)?);
    drop(ControllerStore::open(&second)?);
    fs::copy(log_path(&first), log_path(&second))?;
    let opened = ControllerStore::open(&second);
    assert!(
        matches!(opened, Err(StoreError::Authority(_))),
        "{:?}",
        opened.err()
    );
    Ok(())
}

#[test]
fn test_a_failed_apply_fences_reads_until_restart_replays_the_change() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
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
    let mut store = ControllerStore::open(&path)?;
    assert_eq!(
        store
            .create_instance(NewInstance::new(request, spec("accepted")))?
            .instance
            .id,
        store.find_instance("accepted")?.id
    );
    Ok(())
}

fn probe(path: &Path) -> std::result::Result<Connection, StoreError> {
    let raw = schema::connect(path)?;
    raw.execute_batch(
        "CREATE TABLE IF NOT EXISTS probe (id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
    )?;
    raw.pragma_update(None, "user_version", crate::versions::STORE_SCHEMA)?;
    drop(raw);
    Connection::open(path)
}

fn rows(connection: &Connection) -> std::result::Result<i64, StoreError> {
    Ok(connection.query_row("SELECT COUNT(*) FROM probe", [], |row| row.get(0))?)
}

#[test]
fn test_snapshots_rebuild_a_database_older_than_the_retained_log() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let saved = root.path().join("old.db");
    let mut store = probe(&path)?;
    save_database(&store, &saved)?;
    for id in 0..260 {
        let tx = store.write()?;
        tx.execute("INSERT INTO probe VALUES (?1, 'retained')", [id])?;
        tx.commit()?;
    }
    let purged = store.shared.group.raft.metrics().borrow().purged;
    assert!(purged.is_some_and(|log_id| log_id.index >= SNAPSHOT_ENTRIES));
    drop(store);
    restore_database(&saved, &path)?;
    assert_eq!(rows(&probe(&path)?)?, 260);
    Ok(())
}

#[test]
fn test_unaccepted_writes_are_rejected_and_rolled_back_savepoints_stay_absent() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = probe(&path)?;
    assert!(
        store
            .projection
            .execute("INSERT INTO probe VALUES (99, 'unrecorded')", [])
            .is_err()
    );
    let tx = store.write()?;
    tx.execute_batch(
        "INSERT INTO probe VALUES (1, 'retained'); SAVEPOINT discarded; INSERT INTO
        probe VALUES (2, 'discarded'); ROLLBACK TO discarded; RELEASE discarded;",
    )?;
    tx.commit()?;
    drop(store);
    fs::remove_file(&path)?;
    assert_eq!(rows(&probe(&path)?)?, 1);
    Ok(())
}

#[test]
fn test_offline_inspection_requires_every_committed_change_to_be_applied() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let saved = root.path().join("old.db");
    let mut store = probe(&path)?;
    save_database(&store, &saved)?;
    let tx = store.write()?;
    tx.execute("INSERT INTO probe VALUES (1, 'accepted')", [])?;
    tx.commit()?;
    drop(store);
    check_recovery_projection(&Sqlite::open(&path)?, &path)?;
    restore_database(&saved, &path)?;
    assert!(matches!(
        check_recovery_projection(&Sqlite::open(&path)?, &path),
        Err(StoreError::Authority(_))
    ));
    Ok(())
}

#[test]
fn test_crash_child() -> Result {
    let Some(path) = std::env::var_os("CELL_AUTHORITY_TEST_PATH") else {
        return Ok(());
    };
    let path = PathBuf::from(path);
    let boundary = std::env::var("CELL_AUTHORITY_TEST_BOUNDARY")?;
    let mut store = probe(&path)?;
    let tx = store.write()?;
    tx.execute("INSERT INTO probe VALUES (1, 'accepted')", [])?;
    if boundary == "after_acceptance" {
        tx.commit()?;
    } else {
        mem::forget(tx);
    }
    fs::write(path.with_extension("ready"), b"ready")?;
    loop {
        thread::park();
    }
}

#[test]
fn test_sigkill_at_acceptance_boundaries_keeps_only_accepted_changes() -> Result {
    for boundary in ["before_acceptance", "after_acceptance"] {
        let root = tempfile::tempdir()?;
        let path = root.path().controller_db();
        drop(probe(&path)?);
        let mut child = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "store::authority::tests::test_crash_child",
                "--nocapture",
            ])
            .env("CELL_AUTHORITY_TEST_PATH", &path)
            .env("CELL_AUTHORITY_TEST_BOUNDARY", boundary)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()?;
        let started = Instant::now();
        while !path.with_extension("ready").exists() {
            if let Some(status) = child.try_wait()? {
                return Err(format!("child ended before {boundary}: {status}").into());
            }
            if started.elapsed() > Duration::from_secs(10) {
                child.kill()?;
                child.wait()?;
                return Err(format!("child did not reach {boundary}").into());
            }
            thread::sleep(Duration::from_millis(5));
        }
        child.kill()?;
        let status = child.wait()?;
        assert_eq!(status.signal(), Some(9));
        for _ in 0..2 {
            assert_eq!(
                rows(&probe(&path)?)?,
                i64::from(boundary == "after_acceptance")
            );
        }
    }
    Ok(())
}

#[test]
fn test_second_owner_child() -> Result {
    let Some(path) = std::env::var_os("CELL_OWNER_TEST_PATH") else {
        return Ok(());
    };
    match ControllerStore::open(Path::new(&path)) {
        Err(StoreError::Authority(_)) => Ok(()),
        Err(error) => Err(error.into()),
        Ok(_) => Err("a second process opened controller state".into()),
    }
}

#[test]
fn test_one_process_shares_the_group_and_another_process_is_refused() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut first = ControllerStore::open(&path)?;
    let second = ControllerStore::open(&path)?;
    assert_eq!(first.authority_epoch()?, second.authority_epoch()?);
    first.create_instance(NewInstance::new(RequestId::new(), spec("shared")))?;
    assert_eq!(second.find_instance("shared")?.spec.name, "shared");
    let status = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "store::authority::tests::test_second_owner_child",
            "--nocapture",
        ])
        .env("CELL_OWNER_TEST_PATH", &path)
        .stdout(Stdio::null())
        .status()?;
    assert!(status.success());
    Ok(())
}
