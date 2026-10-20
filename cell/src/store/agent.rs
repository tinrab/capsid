//! A restarted agent never reuses a previous process generation.

use super::{StoreError, WorkerJournal};
use crate::domain::{AgentId, AgentTag};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

pub(super) fn read(connection: &Connection) -> Result<(Option<AgentTag>, u64), StoreError> {
    let version: u32 = connection.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='agent_state')",
        [],
        |r| r.get(0),
    )?;
    if !exists && version < 13 {
        return Ok((None, 0));
    }
    if !exists {
        return Err(StoreError::Conflict(
            "worker agent history is missing".into(),
        ));
    }
    let row: Option<(i64, Option<String>, i64)> = connection
        .query_row(
            "SELECT generation,agent,controller_epoch FROM agent_state WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    match row {
        Some((0, None, 0)) => Ok((None, 0)),
        Some((generation, Some(id), epoch)) if generation > 0 && epoch >= 0 => Ok((
            Some(AgentTag {
                id: id
                    .parse()
                    .map_err(|_| StoreError::Conflict("invalid worker agent identity".into()))?,
                generation: std::num::NonZeroU64::new(
                    u64::try_from(generation).map_err(std::io::Error::other)?,
                )
                .ok_or_else(|| StoreError::Conflict("invalid worker agent generation".into()))?,
            }),
            u64::try_from(epoch).map_err(std::io::Error::other)?,
        )),
        _ => Err(StoreError::Conflict(
            "worker agent history is missing or invalid".into(),
        )),
    }
}

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch("CREATE TABLE IF NOT EXISTS agent_state(id INTEGER PRIMARY KEY CHECK(id=1),
        generation INTEGER NOT NULL CHECK(generation>=0),agent TEXT,controller_epoch INTEGER NOT NULL CHECK(controller_epoch>=0),
        CHECK((generation=0 AND agent IS NULL) OR (generation>0 AND agent IS NOT NULL)));
        INSERT OR IGNORE INTO agent_state VALUES(1,0,NULL,0);")?;
    Ok(())
}

impl WorkerJournal {
    pub(crate) fn begin_agent(&mut self) -> Result<(AgentTag, u64), StoreError> {
        self.begin_node_agent(crate::cluster::Role::Worker)
    }

    pub(crate) fn begin_proxy(&mut self) -> Result<(AgentTag, u64), StoreError> {
        self.begin_node_agent(crate::cluster::Role::Proxy)
    }

    fn begin_node_agent(
        &mut self,
        role: crate::cluster::Role,
    ) -> Result<(AgentTag, u64), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if super::node::read_role(&tx)? != role {
            return Err(StoreError::Conflict(
                "node role cannot run the requested agent".into(),
            ));
        }
        if super::node::read_cluster(&tx)?.is_none() {
            return Err(StoreError::Conflict(
                "worker agent requires enrolled cluster ownership".into(),
            ));
        }
        let (previous, epoch) = read(&tx)?;
        let generation = previous
            .map_or(0, |v| v.generation.get())
            .checked_add(1)
            .filter(|v| *v <= i64::MAX as u64)
            .and_then(std::num::NonZeroU64::new)
            .ok_or_else(|| StoreError::Conflict("worker agent generation exhausted".into()))?;
        let tag = AgentTag {
            id: AgentId::new(),
            generation,
        };
        tx.execute(
            "UPDATE agent_state SET agent=?1,generation=?2 WHERE id=1",
            params![
                tag.id.to_string(),
                i64::try_from(generation.get()).map_err(std::io::Error::other)?
            ],
        )?;
        tx.commit()?;
        Ok((tag, epoch))
    }

    pub(crate) fn accept_controller_epoch(
        &mut self,
        epoch: std::num::NonZeroU64,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (agent, current) = read(&tx)?;
        if agent.is_none() || epoch.get() < current || epoch.get() > i64::MAX as u64 {
            return Err(StoreError::Conflict("controller epoch moved backwards or is invalid; restore accepted controller history".into()));
        }
        tx.execute(
            "UPDATE agent_state SET controller_epoch=?1 WHERE id=1",
            [i64::try_from(epoch.get()).map_err(std::io::Error::other)?],
        )?;
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    type Result = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn generation_and_controller_fence_survive_reopen_and_legacy_migration() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("worker.db");
        let mut journal = WorkerJournal::open(&path)?;
        journal.join_cluster(
            crate::domain::ClusterId::new(),
            &"a".repeat(64),
            crate::cluster::Role::Worker,
        )?;
        let node = journal.node_id()?;
        drop(journal);
        let connection = Connection::open(&path)?;
        connection.execute_batch("DROP TABLE agent_state;PRAGMA user_version=12;INSERT INTO attempts VALUES('retained','opaque retained execution history');")?;
        drop(connection);
        let mut journal = WorkerJournal::open(&path)?;
        assert_eq!(journal.node_id()?, node);
        assert_eq!(
            journal
                .connection
                .query_row("SELECT record FROM attempts", [], |r| r.get::<_, String>(0))?,
            "opaque retained execution history"
        );
        let (first, epoch) = journal.begin_agent()?;
        assert_eq!((first.generation.get(), epoch), (1, 0));
        journal.accept_controller_epoch(std::num::NonZeroU64::new(4).ok_or("zero")?)?;
        assert!(
            journal
                .accept_controller_epoch(std::num::NonZeroU64::new(3).ok_or("zero")?)
                .is_err()
        );
        drop(journal);
        let mut journal = WorkerJournal::open(&path)?;
        let (second, epoch) = journal.begin_agent()?;
        assert_eq!((second.generation.get(), epoch), (2, 4));
        assert_ne!(second.id, first.id);
        Ok(())
    }

    #[test]
    fn damaged_modern_agent_history_is_not_reinitialized() -> Result {
        for damage in [
            "DROP TABLE agent_state",
            "DELETE FROM agent_state",
            "UPDATE agent_state SET generation=1,agent='invalid'",
        ] {
            let root = tempfile::tempdir()?;
            let path = root.path().join("worker.db");
            let journal = WorkerJournal::open(&path)?;
            journal.connection.execute_batch(damage)?;
            drop(journal);
            let before = std::fs::read(&path)?;
            assert!(
                super::super::check_controller_binding(root.path()).is_err(),
                "{damage}"
            );
            assert!(!root.path().join("controller.db").exists());
            assert_eq!(std::fs::read(&path)?, before);
            assert!(WorkerJournal::open(&path).is_err(), "{damage}");
        }
        Ok(())
    }
}
