use std::fs;

use capsid_worker_journal::{WorkerJournal, check_controller_binding};

use crate::testing::{Result, enrolled_journal};

struct Fixture {
    root: tempfile::TempDir,
    journal: WorkerJournal,
}

impl Fixture {
    fn create() -> Result<Self> {
        let root = tempfile::tempdir()?;
        fs::create_dir(root.path().join("worker"))?;
        let (journal, _) = enrolled_journal(&root.path().join("worker/worker.db"))?;
        Ok(Self { root, journal })
    }
}

#[test]
fn test_damaged_modern_execution_projection_is_refused_before_initialization() -> Result {
    for mutation in [
        "DROP TABLE execution_head",
        "DELETE FROM execution_head",
        "DROP TABLE execution_intents",
        "DROP TABLE execution_attempts",
        "DROP TABLE execution_outbox",
    ] {
        let f = Fixture::create()?;
        let path = f.root.path().join("worker/worker.db");
        f.journal.connection.execute_batch(mutation)?;
        drop(f.journal);
        let before = fs::read(&path)?;
        assert!(check_controller_binding(&f.root.path().join("worker")).is_err());
        assert_eq!(before, fs::read(&path)?);
        assert!(WorkerJournal::open(&path).is_err());
        assert!(!f.root.path().join("worker/controller.db").exists());
    }
    Ok(())
}
