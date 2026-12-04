use capsid_host::StateLayout;
use capsid_worker_journal::{WorkerJournal, check_controller_binding};

use crate::testing::Result;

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
