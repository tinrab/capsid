use std::path::PathBuf;

use capsid_core::testing::Result;
use capsid_host::StateRoot;

use super::*;
use crate::{Authority, ReplicatedConnection, testing::save_database};

// A controller that stopped after it wrote an entry which it never learned to be
// committed: its databases and what it applied are from before that.
struct Stopped {
    directory: tempfile::TempDir,

    node: NodeId,
}

impl Stopped {
    fn create() -> Result<Self> {
        let stopped = Self {
            directory: tempfile::tempdir()?,
            node: NodeId::new(),
        };
        let path = stopped.controller();
        let kept = stopped.directory.path().join("kept.db");
        {
            let authority = Authority::isolated(&path)?;
            let mut registry = ReplicatedConnection::open_registry(&authority)?;
            let tx = registry.write()?;
            tx.execute(
                "INSERT INTO controller_epoch (id, generation) VALUES (1, 7)",
                [],
            )?;
            tx.execute(
                "INSERT INTO controllers (member, node, address) VALUES (1, ?1, '10.0.0.1:7000')",
                [stopped.node],
            )?;
            tx.commit()?;
            let mut store = ReplicatedConnection::open_controller(&authority)?;
            insert(&mut store, "applied")?;
            save_database(&store, &kept)?;
        }

        let applied = stopped.progress()?;
        {
            let authority = Authority::isolated(&path)?;
            insert(
                &mut ReplicatedConnection::open_controller(&authority)?,
                "tail",
            )?;
        }

        fs::remove_file(&path)?;
        fs::rename(&kept, &path)?;
        stopped.log()?.execute(
            "UPDATE raft_meta SET value = ?1 WHERE key = 'progress'",
            [applied],
        )?;
        Ok(stopped)
    }

    fn controller(&self) -> PathBuf {
        StateRoot::new(self.directory.path()).controller_db()
    }

    fn log(&self) -> Result<Connection> {
        Ok(Connection::open(log_path(&self.controller()))?)
    }

    fn progress(&self) -> Result<String> {
        Ok(self.log()?.query_row(
            "SELECT value FROM raft_meta WHERE key = 'progress'",
            [],
            |row| row.get(0),
        )?)
    }

    fn rebuild(&self) -> Result<(PathBuf, Succession)> {
        let directory = self.directory.path().join("rebuilt");
        fs::create_dir(&directory)?;
        let succession = rebuild(
            &self.controller(),
            &directory,
            &Successor {
                node: self.node,
                endpoint: None,
                revoke: Vec::new(),
                now: UnixMillis::now(),
            },
        )?;
        Ok((StateRoot::new(directory).controller_db(), succession))
    }
}

fn insert(store: &mut ReplicatedConnection, node: &str) -> Result {
    let tx = store.write()?;
    tx.execute("INSERT INTO execution_channels VALUES (?1, '{}')", [node])?;
    Ok(tx.commit()?)
}

fn channels(controller: &Path) -> Result<Vec<String>> {
    let connection = Connection::open(controller)?;
    let mut statement = connection.prepare("SELECT node FROM execution_channels ORDER BY node")?;
    let nodes = statement.query_map([], |row| row.get(0))?;
    Ok(nodes.collect::<rusqlite::Result<_>>()?)
}

#[test]
fn test_an_era_is_a_time_and_never_repeats() {
    let at = |seconds: u64| UnixMillis::from_ms(FIRST_ERA.as_ms() + seconds * 1_000);
    assert_eq!(next_era(7, at(100)), 100);
    assert_eq!(next_era(100 << ERA_BITS | 7, at(100)), 101);
    assert_eq!(next_era(100 << ERA_BITS, UnixMillis::from_ms(0)), 101);
}

#[test]
fn test_a_rebuild_applies_the_entries_that_nobody_confirmed() -> Result {
    let stopped = Stopped::create()?;
    let survivor = inspect_survivor(&stopped.controller())?;
    assert_eq!(survivor.last, survivor.applied + 1);
    assert_eq!(channels(&stopped.controller())?, ["applied"]);

    let (rebuilt, succession) = stopped.rebuild()?;
    assert_eq!(succession.index, survivor.last);
    assert_eq!(channels(&rebuilt)?, ["applied", "tail"]);
    assert_eq!(
        channels(&stopped.controller())?,
        ["applied"],
        "the survivor keeps its own state"
    );

    let authority = Authority::isolated(&rebuilt)?;
    assert!(authority.leadership().is_leader());
    assert!(authority.era() > 0);
    insert(
        &mut ReplicatedConnection::open_controller(&authority)?,
        "after",
    )
}

#[test]
fn test_a_rebuild_refuses_a_log_with_a_gap_and_a_controller_that_never_joined() -> Result {
    let stopped = Stopped::create()?;
    let last = inspect_survivor(&stopped.controller())?.last;
    stopped.log()?.execute(
        "UPDATE raft_log
         SET position = position + 1,
             record = json_set(record, '$.log_id.index', position + 1)
         WHERE position = ?1",
        [last],
    )?;
    let refused = stopped.rebuild();
    assert!(
        matches!(&refused, Err(error) if format!("{error:?}").contains("lacks entry")),
        "{refused:?}"
    );

    LogStore::open(&log_path(&stopped.controller()))?.put_label(JOINING_LABEL, "true")?;
    assert!(inspect_survivor(&stopped.controller()).is_err());
    Ok(())
}
