use std::num::NonZeroU64;

use cell_model::{
    AgentId, AgentTag,
    cluster::{Role, WorkerSession},
};
use rusqlite::{Connection, OptionalExtension, params};

use super::{StoreError, Transactions, WorkerJournal, node};

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct AgentState {
    pub agent: Option<AgentTag>,

    pub controller_epoch: u64,
}

pub(crate) struct StartedAgent {
    pub tag: AgentTag,

    pub controller_epoch: u64,
}

pub(crate) fn check_session(
    connection: &Connection,
    session: &WorkerSession,
) -> Result<(), StoreError> {
    let cluster = node::read_cluster(connection)?;
    let state = read(connection)?;
    if cluster.map(|(cluster, _)| cluster) != Some(session.cluster)
        || node::read_identity(connection)? != session.node
        || state.agent != Some(session.agent)
        || state.controller_epoch != session.controller_epoch.get()
    {
        return Err(StoreError::Conflict(
            "message does not belong to the current enrolled worker session".into(),
        ));
    }
    Ok(())
}

pub(crate) fn read(connection: &Connection) -> Result<AgentState, StoreError> {
    let row: Option<(i64, Option<String>, i64)> = connection
        .query_row(
            "SELECT generation, agent, controller_epoch FROM agent_state WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    match row {
        Some((0, None, 0)) => Ok(AgentState {
            agent: None,
            controller_epoch: 0,
        }),
        Some((generation, Some(id), epoch)) if generation > 0 && epoch >= 0 => Ok(AgentState {
            agent: Some(AgentTag {
                id: id
                    .parse()
                    .map_err(|_| StoreError::Corrupt("worker agent identity"))?,
                generation: NonZeroU64::new(
                    u64::try_from(generation)
                        .map_err(|_| StoreError::Corrupt("worker agent generation"))?,
                )
                .ok_or_else(|| StoreError::Corrupt("worker agent generation"))?,
            }),
            controller_epoch: u64::try_from(epoch)
                .map_err(|_| StoreError::Corrupt("controller epoch"))?,
        }),
        _ => Err(StoreError::Conflict(
            "worker agent history is missing or invalid".into(),
        )),
    }
}

impl WorkerJournal {
    pub(crate) fn begin_agent(&mut self) -> Result<StartedAgent, StoreError> {
        self.begin_node_agent(Role::Worker)
    }

    pub(crate) fn begin_proxy(&mut self) -> Result<StartedAgent, StoreError> {
        self.begin_node_agent(Role::Proxy)
    }

    fn begin_node_agent(&mut self, role: Role) -> Result<StartedAgent, StoreError> {
        let tx = self.connection.write()?;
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

        let state = read(&tx)?;
        let generation = state
            .agent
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
            "UPDATE agent_state SET agent = ?1, generation = ?2 WHERE id = 1",
            params![
                tag.id,
                i64::try_from(generation.get()).map_err(|_| StoreError::Conflict(
                    "worker agent generation exhausted".into()
                ))?
            ],
        )?;
        tx.commit()?;
        Ok(StartedAgent {
            tag,
            controller_epoch: state.controller_epoch,
        })
    }

    pub(crate) fn accept_controller_epoch(&mut self, epoch: NonZeroU64) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let state = read(&tx)?;
        if state.agent.is_none()
            || epoch.get() < state.controller_epoch
            || epoch.get() > i64::MAX as u64
        {
            return Err(StoreError::Conflict("controller epoch moved backwards or is invalid; restore accepted controller history".into()));
        }

        tx.execute(
            "UPDATE agent_state SET controller_epoch = ?1 WHERE id = 1",
            [i64::try_from(epoch.get()).map_err(|_| StoreError::Corrupt("controller epoch"))?],
        )?;
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{host::StateLayout, store::check_controller_binding, testing::Result};

    #[test]
    fn test_generation_and_controller_fence_survive_reopen() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().worker_db();
        let mut journal = WorkerJournal::open(&path)?;
        journal.join_cluster(cell_model::ClusterId::new(), &"a".repeat(64), Role::Worker)?;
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
}
