use std::{
    env, fs, mem,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use capsid_core::testing::Result;
use capsid_database::{StoreError, schema};
use capsid_host::StateRoot;
use capsid_model::versions;
use rusqlite::{Connection as Sqlite, backup::Backup};

use crate::{
    Authority, ReplicatedConnection, check_recovery_projection, group::SNAPSHOT_ENTRIES, log_path,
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

// A controller database with one replicated table and no store schema.
fn probe(path: &Path) -> Result<ReplicatedConnection> {
    let raw = schema::connect(path)?;
    raw.execute_batch(
        "CREATE TABLE IF NOT EXISTS probe (id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
    )?;
    raw.pragma_update(None, "user_version", versions::STORE_SCHEMA)?;
    drop(raw);
    Ok(ReplicatedConnection::open_controller(
        &Authority::isolated(path)?,
    )?)
}

fn rows(connection: &ReplicatedConnection) -> Result<i64> {
    Ok(connection.query_row("SELECT COUNT(*) FROM probe", [], |row| row.get(0))?)
}

#[test]
fn test_another_controllers_log_is_rejected() -> Result {
    let root = tempfile::tempdir()?;
    let first = root.path().join("first.db");
    let second = root.path().join("second.db");
    drop(ReplicatedConnection::open_controller(
        &Authority::isolated(&first)?,
    )?);
    drop(ReplicatedConnection::open_controller(
        &Authority::isolated(&second)?,
    )?);
    fs::copy(log_path(&first), log_path(&second))?;
    let opened = Authority::isolated(&second);
    assert!(
        matches!(opened, Err(StoreError::Authority(_))),
        "{:?}",
        opened.err()
    );
    Ok(())
}

#[test]
fn test_snapshots_rebuild_a_database_older_than_the_retained_log() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let saved = root.path().join("old.db");
    let mut store = probe(&path)?;
    save_database(&store, &saved)?;
    for id in 0..260 {
        let tx = store.write()?;
        tx.execute("INSERT INTO probe VALUES (?1, 'retained')", [id])?;
        tx.commit()?;
    }
    let purged = store.replica.purged_index();
    assert!(purged.is_some_and(|index| index >= SNAPSHOT_ENTRIES));
    drop(store);
    restore_database(&saved, &path)?;
    assert_eq!(rows(&probe(&path)?)?, 260);
    Ok(())
}

#[test]
fn test_unaccepted_writes_are_rejected_and_rolled_back_savepoints_stay_absent() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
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
fn test_a_poisoned_replica_neither_leads_nor_reads_until_it_starts_again() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = probe(&path)?;
    let tx = store.write()?;
    tx.execute("INSERT INTO probe VALUES (1, 'committed')", [])?;
    tx.commit()?;
    let authority = Authority(Arc::clone(&store.replica));
    assert!(authority.leadership().is_leader());

    store.replica.poisoned.send_replace(true);
    assert!(authority.is_poisoned());
    assert!(!authority.leadership().is_leader());
    assert!(rows(&store).is_err());
    assert!(store.write().is_err());

    drop(store);
    drop(authority);
    assert_eq!(rows(&probe(&path)?)?, 1);
    Ok(())
}

#[test]
fn test_offline_inspection_requires_every_committed_change_to_be_applied() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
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
    let Some(path) = env::var_os("CAPSID_AUTHORITY_TEST_PATH") else {
        return Ok(());
    };
    let path = PathBuf::from(path);
    let boundary = env::var("CAPSID_AUTHORITY_TEST_BOUNDARY")?;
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
        let path = StateRoot::new(root.path()).controller_db();
        drop(probe(&path)?);
        let mut child = Command::new(env::current_exe()?)
            .args(["--exact", "tests::test_crash_child", "--nocapture"])
            .env("CAPSID_AUTHORITY_TEST_PATH", &path)
            .env("CAPSID_AUTHORITY_TEST_BOUNDARY", boundary)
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
