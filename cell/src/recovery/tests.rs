use super::*;

#[test]
fn test_absence_allows_startup_without_creating_state() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    check(root.path())?;
    assert_eq!(fs::read_dir(root.path())?.count(), 0);
    Ok(())
}

#[test]
fn test_every_existing_fence_blocks_without_parsing_it() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("recovery.json");
    for bytes in [b"".as_slice(), b"partial", b"{\"schema_version\":999}"] {
        fs::write(&path, bytes)?;
        assert!(check(root.path()).is_err());
        assert_eq!(fs::read(&path)?, bytes);
    }
    fs::remove_file(&path)?;
    fs::create_dir(&path)?;
    assert!(check(root.path()).is_err());
    Ok(())
}

#[test]
fn test_dangling_fence_cannot_bypass_recovery() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    std::os::unix::fs::symlink("missing", root.path().join("recovery.json"))?;
    assert!(check(root.path()).is_err());
    Ok(())
}

pub(crate) fn node() -> io::Result<tempfile::TempDir> {
    let root = tempfile::tempdir()?;
    fs::write(root.path().join("daemon.lock"), b"")?;
    crate::store::ControllerStore::open(&root.path().join("controller.db"))
        .map_err(io::Error::other)?;
    crate::store::WorkerJournal::open(&root.path().join("worker.db")).map_err(io::Error::other)?;
    let images = Connection::open(root.path().join("images.db")).map_err(io::Error::other)?;
    images
        .execute_batch(
            "CREATE TABLE preparations(id TEXT PRIMARY KEY,record TEXT NOT NULL);
        PRAGMA user_version=2;",
        )
        .map_err(io::Error::other)?;
    Ok(root)
}

#[test]
fn test_inventory_preserves_the_fence_and_rejects_an_active_daemon_lock() -> io::Result<()> {
    let root = node()?;
    fs::write(root.path().join("recovery.json"), b"partial")?;
    let report = inspect(root.path())?;
    assert!(report.quiescent && report.fenced);
    assert_eq!(fs::read(root.path().join("recovery.json"))?, b"partial");
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .open(root.path().join("daemon.lock"))?;
    lock.try_lock().map_err(io::Error::other)?;
    assert!(inspect(root.path()).is_err());
    Ok(())
}

#[test]
fn test_controller_rollback_cannot_hide_a_completed_worker_attempt() -> io::Result<()> {
    let root = node()?;
    let record = WorkerRecord {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        host_boot_id: host::boot_id()?,
        supervisor: None,
        observed: crate::domain::ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::TerminationConfirmed,
    };
    let mut worker = crate::store::WorkerJournal::open(&root.path().join("worker.db"))
        .map_err(io::Error::other)?;
    worker.save(&record).map_err(io::Error::other)?;
    let database_before = fs::read(root.path().join("worker.db"))?;
    let wal_before = fs::read(root.path().join("worker.db-wal"))?;
    assert!(check_worker_history(root.path()).is_err());
    let report = inspect(root.path())?;
    assert!(!report.quiescent);
    assert!(report.blockers.iter().any(|blocker| matches!(blocker, Blocker::UnrecognizedAttempt { attempt, .. } if *attempt == record.attempt)));
    assert_eq!(fs::read(root.path().join("worker.db"))?, database_before);
    assert_eq!(fs::read(root.path().join("worker.db-wal"))?, wal_before);
    Ok(())
}

#[test]
fn test_inventory_never_terminates_a_worker_after_its_guard_dies() -> io::Result<()> {
    let root = node()?;
    let mut worker = process::Command::new("sleep").arg("60").spawn()?;
    let result = (|| {
        let id = PreparationId::new();
        let directory = root.path().join("preparations").join(id.to_string());
        fs::create_dir_all(&directory)?;
        let mut dead_owner = host::process_identity(process::id())?;
        dead_owner.start_ticks += 1;
        host::atomic_json(
            &directory.join("guard.json"),
            &serde_json::json!({
                "schema_version":1,"id":id,"attempt":AttemptId::new(),"host_boot_id":host::boot_id()?,
                "owner":dead_owner,"worker":host::process_identity(worker.id())?,
                "deadline_uptime_ms":1,"outcome":null
            }),
        )?;
        inspect(root.path())
    })();
    let alive = worker.try_wait();
    let _ = worker.kill();
    worker.wait()?;
    assert!(
        alive?.is_none(),
        "read-only inventory killed the builder worker"
    );
    let report = result?;
    assert!(!report.quiescent);
    assert!(
        report
            .blockers
            .iter()
            .any(|blocker| matches!(blocker, Blocker::Preparation { .. }))
    );
    Ok(())
}

#[test]
fn test_unknown_database_versions_and_symlink_receipts_fail_closed() -> io::Result<()> {
    let root = node()?;
    let images = Connection::open(root.path().join("images.db")).map_err(io::Error::other)?;
    images
        .pragma_update(None, "user_version", 999)
        .map_err(io::Error::other)?;
    assert!(inspect(root.path()).is_err());
    images
        .pragma_update(None, "user_version", 2)
        .map_err(io::Error::other)?;
    fs::create_dir(root.path().join("disk-leases"))?;
    std::os::unix::fs::symlink("missing", root.path().join("disk-leases/fake.json"))?;
    assert!(inspect(root.path()).is_err());
    Ok(())
}

#[test]
fn test_the_current_attempt_need_not_already_be_in_history() -> io::Result<()> {
    let root = node()?;
    let mut controller = crate::store::ControllerStore::open(&root.path().join("controller.db"))
        .map_err(io::Error::other)?;
    let spec: crate::domain::InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"example","image":"image","argv":["/app"],"env":{},
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))
    .map_err(io::Error::other)?;
    let instance = controller
        .create(crate::domain::RequestId::new(), spec)
        .map_err(io::Error::other)?
        .instance;
    let mut worker = crate::store::WorkerJournal::open(&root.path().join("worker.db"))
        .map_err(io::Error::other)?;
    worker
        .save(&WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: host::boot_id()?,
            supervisor: None,
            observed: crate::domain::ObservedState::Stopped { outcome: None },
            cleanup: CleanupState::TerminationConfirmed,
        })
        .map_err(io::Error::other)?;
    assert!(inspect(root.path())?.quiescent);
    check_worker_history(root.path())?;
    Ok(())
}

#[test]
fn test_a_new_node_does_not_require_an_existing_worker_database() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    crate::store::ControllerStore::open(&root.path().join("controller.db"))
        .map_err(io::Error::other)?;
    check_worker_history(root.path())?;
    assert!(!root.path().join("worker.db").exists());
    Ok(())
}
