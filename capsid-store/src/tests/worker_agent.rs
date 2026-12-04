use std::num::NonZeroU64;

use capsid_host::StateLayout;
use capsid_model::cluster::Role;
use capsid_worker_journal::{WorkerJournal, agent::*};

use crate::{check_controller_binding, testing::Result};

#[test]
fn test_generation_and_controller_fence_survive_reopen() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().worker_db();
    let mut journal = WorkerJournal::open(&path)?;
    journal.join_cluster(
        capsid_model::ClusterId::new(),
        &"a".repeat(64),
        Role::Worker,
    )?;
    let first = journal.begin_agent()?;
    assert_eq!((first.tag.generation.get(), first.controller_epoch), (1, 0));
    journal.accept_controller_epoch(NonZeroU64::new(4).ok_or("zero")?)?;
    assert!(
        journal
            .accept_controller_epoch(NonZeroU64::new(3).ok_or("zero")?)
            .is_err()
    );
    drop(journal);
    let mut journal = WorkerJournal::open(&path)?;
    let second = journal.begin_agent()?;
    assert_eq!(
        (second.tag.generation.get(), second.controller_epoch),
        (2, 4)
    );
    assert_ne!(second.tag.id, first.tag.id);
    Ok(())
}

#[test]
fn test_damaged_modern_agent_history_is_not_reinitialized() -> Result {
    for damage in [
        "DROP TABLE agent_state",
        "DELETE FROM agent_state",
        "UPDATE agent_state SET generation=1,agent='invalid'",
    ] {
        let root = tempfile::tempdir()?;
        let path = root.path().worker_db();
        let journal = WorkerJournal::open(&path)?;
        journal.connection.execute_batch(damage)?;
        drop(journal);
        let before = std::fs::read(&path)?;
        assert!(check_controller_binding(root.path()).is_err(), "{damage}");
        assert!(!root.path().controller_db().exists());
        assert_eq!(std::fs::read(&path)?, before);
        assert!(WorkerJournal::open(&path).is_err(), "{damage}");
    }
    Ok(())
}
