use std::fs;

use capsid_authority::Authority;
use capsid_host::StateLayout;
use capsid_worker_journal::{WorkerJournal, check_controller_binding};

use crate::{ControllerStore, testing::Result};

#[test]
fn test_worker_identity_survives_reopen_and_controller_rebuild() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().worker_db();
    let mut controller =
        ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let mut journal = WorkerJournal::open(&path)?;
    let id = journal.node_id()?;
    journal.bind_authority(&controller.authority_epoch()?)?;
    drop(journal);
    let expected_epoch = controller.authority_epoch()?;
    drop(controller);
    fs::remove_file(root.path().controller_db())?;
    controller = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    assert_eq!(controller.authority_epoch()?, expected_epoch);
    assert_eq!(WorkerJournal::open(&path)?.node_id()?, id);
    assert_ne!(
        WorkerJournal::open(&root.path().join("other.db"))?.node_id()?,
        id
    );
    Ok(())
}

#[test]
fn test_modern_missing_or_malformed_identity_is_not_regenerated() -> Result {
    for damage in [
        "DROP TABLE node_identity",
        "DELETE FROM node_identity",
        "UPDATE node_identity SET node='not-a-node-id'",
    ] {
        let root = tempfile::tempdir()?;
        let path = root.path().worker_db();
        let journal = WorkerJournal::open(&path)?;
        journal.connection.execute_batch(damage)?;
        drop(journal);
        let before = fs::read(&path)?;
        assert!(check_controller_binding(root.path()).is_err(), "{damage}");
        assert!(!root.path().controller_db().exists());
        assert_eq!(fs::read(&path)?, before);
        assert!(WorkerJournal::open(&path).is_err(), "{damage}");
    }
    Ok(())
}

#[test]
fn test_modern_role_damage_is_rejected_before_migration_can_recreate_it() -> Result {
    for damage in ["DELETE FROM node_role", "DROP TABLE node_role"] {
        let root = tempfile::tempdir()?;
        let path = root.path().worker_db();
        let journal = WorkerJournal::open(&path)?;
        journal.connection.execute_batch(damage)?;
        drop(journal);
        assert!(WorkerJournal::open(&path).is_err());
        assert!(check_controller_binding(root.path()).is_err());
    }
    Ok(())
}
