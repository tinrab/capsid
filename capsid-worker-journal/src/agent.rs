use std::num::NonZeroU64;

use capsid_database::{Result, StoreError, records, sql::Transactions};
use capsid_model::{
    AgentId, AgentTag,
    cluster::{Role, WorkerSession},
};
use rusqlite::{Connection, OptionalExtension, params};

use crate::{WorkerJournal, next, node};

const STATE: &str = "SELECT generation, agent, controller_epoch FROM agent_state WHERE id = 1";

const BEGIN: &str = "UPDATE agent_state SET agent = ?1, generation = ?2 WHERE id = 1";

const ACCEPT_EPOCH: &str = "UPDATE agent_state SET controller_epoch = ?1 WHERE id = 1";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct AgentState {
    pub(crate) agent: Option<AgentTag>,

    pub(crate) controller_epoch: u64,
}

pub struct StartedAgent {
    pub tag: AgentTag,

    pub controller_epoch: u64,
}

pub(crate) fn check_session(connection: &Connection, session: &WorkerSession) -> Result<()> {
    let cluster = node::get_cluster(connection)?;
    let state = find_state(connection)?;
    if cluster.map(|(cluster, _)| cluster) != Some(session.cluster)
        || node::find_identity(connection)? != session.node
        || state.agent != Some(session.agent)
        || state.controller_epoch != session.controller_epoch.get()
    {
        return Err(StoreError::conflict(
            "message does not belong to the current enrolled worker session",
        ));
    }
    Ok(())
}

pub(crate) fn find_state(connection: &Connection) -> Result<AgentState> {
    let row: Option<(i64, Option<AgentId>, i64)> = connection
        .query_row(STATE, [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .optional()?;
    match row {
        Some((0, None, 0)) => Ok(AgentState {
            agent: None,
            controller_epoch: 0,
        }),
        Some((generation, Some(id), epoch)) if generation > 0 && epoch >= 0 => Ok(AgentState {
            agent: Some(AgentTag {
                id,
                generation: NonZeroU64::new(records::unsigned(generation)?).ok_or_else(|| {
                    StoreError::corrupt("stored worker agent generation is corrupt")
                })?,
            }),
            controller_epoch: records::unsigned(epoch)?,
        }),
        _ => Err(StoreError::corrupt(
            "worker agent history is missing or invalid",
        )),
    }
}

impl WorkerJournal {
    pub fn begin_agent(&mut self) -> Result<StartedAgent> {
        self.begin_node_agent(Role::Worker)
    }

    pub fn begin_proxy(&mut self) -> Result<StartedAgent> {
        self.begin_node_agent(Role::Proxy)
    }

    fn begin_node_agent(&mut self, role: Role) -> Result<StartedAgent> {
        let tx = self.connection.write()?;
        if node::find_role(&tx)? != role {
            return Err(StoreError::conflict(
                "node role cannot run the requested agent",
            ));
        }

        if node::get_cluster(&tx)?.is_none() {
            return Err(StoreError::conflict(
                "worker agent requires enrolled cluster ownership",
            ));
        }

        let state = find_state(&tx)?;
        let generation = next(
            state.agent.map_or(0, |agent| agent.generation.get()),
            "worker agent generation",
        )?;
        let tag = AgentTag {
            id: AgentId::new(),
            generation,
        };
        tx.execute(BEGIN, params![tag.id, records::signed(generation.get())?])?;
        tx.commit()?;
        Ok(StartedAgent {
            tag,
            controller_epoch: state.controller_epoch,
        })
    }

    pub fn accept_controller_epoch(&mut self, epoch: NonZeroU64) -> Result<()> {
        let tx = self.connection.write()?;
        let state = find_state(&tx)?;
        let stored = i64::try_from(epoch.get());
        if state.agent.is_none() || epoch.get() < state.controller_epoch || stored.is_err() {
            return Err(StoreError::conflict(
                "controller epoch moved backwards or is invalid; restore accepted controller history",
            ));
        }

        tx.execute(ACCEPT_EPOCH, [records::signed(epoch.get())?])?;
        tx.commit()?;
        Ok(())
    }
}
