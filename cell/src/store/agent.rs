use std::num::NonZeroU64;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use super::{StoreError, WorkerJournal};
use crate::domain::{AgentId, AgentTag};

pub(crate) fn read(connection: &Connection) -> Result<(Option<AgentTag>, u64), StoreError> {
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
                    .map_err(|_| StoreError::Corrupt("worker agent identity"))?,
                generation: NonZeroU64::new(
                    u64::try_from(generation)
                        .map_err(|_| StoreError::Corrupt("worker agent generation"))?,
                )
                .ok_or_else(|| StoreError::Corrupt("worker agent generation"))?,
            }),
            u64::try_from(epoch).map_err(|_| StoreError::Corrupt("controller epoch"))?,
        )),
        _ => Err(StoreError::Conflict(
            "worker agent history is missing or invalid".into(),
        )),
    }
}

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch("CREATE TABLE agent_state(id INTEGER PRIMARY KEY CHECK(id=1),
        generation INTEGER NOT NULL CHECK(generation>=0),agent TEXT,controller_epoch INTEGER NOT NULL CHECK(controller_epoch>=0),
        CHECK((generation=0 AND agent IS NULL) OR (generation>0 AND agent IS NOT NULL)));
        INSERT INTO agent_state VALUES(1,0,NULL,0);")?;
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
            .and_then(NonZeroU64::new)
            .ok_or_else(|| StoreError::Conflict("worker agent generation exhausted".into()))?;
        let tag = AgentTag {
            id: AgentId::new(),
            generation,
        };
        tx.execute(
            "UPDATE agent_state SET agent=?1,generation=?2 WHERE id=1",
            params![
                tag.id.to_string(),
                i64::try_from(generation.get()).map_err(|_| StoreError::Conflict(
                    "worker agent generation exhausted".into()
                ))?
            ],
        )?;
        tx.commit()?;
        Ok((tag, epoch))
    }

    pub(crate) fn accept_controller_epoch(&mut self, epoch: NonZeroU64) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (agent, current) = read(&tx)?;
        if agent.is_none() || epoch.get() < current || epoch.get() > i64::MAX as u64 {
            return Err(StoreError::Conflict("controller epoch moved backwards or is invalid; restore accepted controller history".into()));
        }

        tx.execute(
            "UPDATE agent_state SET controller_epoch=?1 WHERE id=1",
            [i64::try_from(epoch.get()).map_err(|_| StoreError::Corrupt("controller epoch"))?],
        )?;
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host::StateLayout;

    type Result = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn test_generation_and_controller_fence_survive_reopen() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().worker_db();
        let mut journal = WorkerJournal::open(&path)?;
        journal.join_cluster(
            crate::domain::ClusterId::new(),
            &"a".repeat(64),
            crate::cluster::Role::Worker,
        )?;
        let (first, epoch) = journal.begin_agent()?;
        assert_eq!((first.generation.get(), epoch), (1, 0));
        journal.accept_controller_epoch(NonZeroU64::new(4).ok_or("zero")?)?;
        assert!(
            journal
                .accept_controller_epoch(NonZeroU64::new(3).ok_or("zero")?)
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
            assert!(
                super::super::check_controller_binding(root.path()).is_err(),
                "{damage}"
            );
            assert!(!root.path().controller_db().exists());
            assert_eq!(std::fs::read(&path)?, before);
            assert!(WorkerJournal::open(&path).is_err(), "{damage}");
        }
        Ok(())
    }
}
