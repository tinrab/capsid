use std::collections::HashSet;

use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use super::{StoreError, Transactions, WorkerJournal};
use crate::{
    domain::{AttemptId, DesiredState, InstanceId, ObservedState},
    execution::Command,
    remote_management::{self as protocol, Intent, Observation, State},
    store::{Resource, records},
    worker::{CleanupState, WorkerRecord},
};

const WORKER_TABLES: &str = "
    SELECT EXISTS(
        SELECT 1 FROM sqlite_schema WHERE name = 'execution_management' AND type = 'table'
    )";

const INVALID_LAUNCH_OWNERSHIP: &str = "
    SELECT EXISTS(
        SELECT 1 FROM execution_management
        WHERE json_type(record, '$.started') IS NULL
        OR json_type(record, '$.started') NOT IN ('true', 'false')
    )";

const LOCALS: &str = "
    SELECT record FROM execution_management WHERE ?1 IS NULL OR instance = ?1 ORDER BY rowid";

const SAVE_LOCAL: &str = "
    INSERT INTO execution_management VALUES (?1, ?2, ?3)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const ATTEMPT_COLLISION: &str = "
    SELECT EXISTS(SELECT 1 FROM execution_attempts WHERE attempt = ?1)
    OR EXISTS(SELECT 1 FROM attempts WHERE id = ?1)
    OR EXISTS(SELECT 1 FROM execution_retired_attempts WHERE attempt = ?1)
    OR EXISTS(SELECT 1 FROM execution_management WHERE id = ?1)";

pub(crate) fn check_worker_tables(connection: &Connection) -> Result<(), StoreError> {
    if !records::exists(connection, WORKER_TABLES, [])? {
        return Err(StoreError::Conflict(
            "worker management projection is missing".into(),
        ));
    }

    if records::exists(connection, INVALID_LAUNCH_OWNERSHIP, [])? {
        return Err(StoreError::Conflict(
            "worker management launch ownership is missing or invalid".into(),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Local {
    pub intent: Intent,
    pub state: State,
    pub receipt: Option<cell_protocol::copy::Receipt>,
    pub confirmed: bool,
    pub started: bool,
}

pub(crate) fn locals(
    connection: &Connection,
    instance: Option<InstanceId>,
) -> Result<Vec<Local>, StoreError> {
    records::list(connection, LOCALS, [instance])
}

fn find_local(connection: &Connection, id: AttemptId) -> Result<Local, StoreError> {
    locals(connection, None)?
        .into_iter()
        .find(|local| local.intent.id == id)
        .ok_or_else(|| StoreError::not_found(Resource::ManagementIntent, id.to_string()))
}

pub(crate) fn save_local(connection: &Connection, value: &Local) -> Result<(), StoreError> {
    connection.execute(
        SAVE_LOCAL,
        params![
            value.intent.id,
            value.intent.instance,
            records::encode(value)?
        ],
    )?;
    Ok(())
}

pub(crate) fn worker_observations(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Vec<Observation>, StoreError> {
    Ok(locals(connection, Some(instance))?
        .into_iter()
        .map(|value| Observation {
            id: value.intent.id,
            state: value.state,
        })
        .collect())
}

pub(crate) fn accept(connection: &Connection, command: &Command) -> Result<(), StoreError> {
    let parent = &command.instance;
    let fail = |message: &'static str| StoreError::invalid(message);
    let previous = locals(connection, Some(parent.id))?;
    let mut ids = HashSet::new();
    if command.management.len() > protocol::CAPACITY {
        return Err(fail("too many management intents"));
    }

    for incoming in &command.management {
        incoming.validate()?;
        if incoming.instance != parent.id || !ids.insert(incoming.id) {
            return Err(fail("management grant has duplicate or foreign ownership"));
        }
        if let Some(old) = previous.iter().find(|old| old.intent.id == incoming.id) {
            if !old.intent.accepts(incoming) {
                return Err(fail(
                    "management grant changed immutable identity or reopened",
                ));
            }
            if !old.state.terminated()
                && (parent.desired != DesiredState::Stopped
                    || parent.attempt != incoming.source_attempt)
            {
                return Err(fail(
                    "application command conflicts with an active management owner",
                ));
            }
        } else {
            let collision = records::exists(connection, ATTEMPT_COLLISION, [incoming.id])?;
            let proof: Option<WorkerRecord> = records::get(
                connection,
                "SELECT record FROM attempts WHERE id = ?1",
                [incoming.source_attempt],
            )?;
            if collision
                || command
                    .attempts
                    .iter()
                    .any(|attempt| attempt.id == incoming.id)
                || parent.desired != DesiredState::Stopped
                || parent.attempt != incoming.source_attempt
                || !matches!(
                    parent.observed,
                    ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                )
                || proof.is_none_or(|proof| {
                    proof.instance != parent.id || proof.cleanup == CleanupState::Pending
                })
            {
                return Err(fail(
                    "management grant lacks exclusive stopped application ownership",
                ));
            }
        }
    }

    let dropped = previous
        .iter()
        .filter(|old| !ids.contains(&old.intent.id))
        .count();
    let added = command
        .management
        .iter()
        .filter(|incoming| !previous.iter().any(|old| old.intent.id == incoming.id))
        .count();
    if locals(connection, None)?
        .len()
        .saturating_sub(dropped)
        .saturating_add(added)
        > protocol::CAPACITY
    {
        return Err(StoreError::Busy("worker management capacity is full"));
    }

    let live = command
        .management
        .iter()
        .filter(|incoming| {
            previous
                .iter()
                .find(|old| old.intent.id == incoming.id)
                .is_none_or(|old| !old.state.terminated())
        })
        .count();
    if live > 1 {
        return Err(fail("instance has more than one active management owner"));
    }

    for old in &previous {
        if !ids.contains(&old.intent.id) {
            if !old.state.released() || !old.confirmed {
                return Err(fail(
                    "command drops management ownership before acknowledged scratch release",
                ));
            }

            connection.execute(
                "INSERT OR IGNORE INTO execution_retired_attempts VALUES (?1, ?2)",
                params![old.intent.id, parent.id],
            )?;
            connection.execute(
                "DELETE FROM execution_management WHERE id = ?1",
                [old.intent.id],
            )?;
        }
    }

    for incoming in &command.management {
        let mut local = previous
            .iter()
            .find(|old| old.intent.id == incoming.id)
            .cloned()
            .unwrap_or_else(|| Local {
                intent: incoming.clone(),
                state: State::Reserved,
                receipt: None,
                confirmed: false,
                started: false,
            });
        local.intent = incoming.clone();
        save_local(connection, &local)?;
    }
    Ok(())
}

pub(crate) fn confirmed(connection: &Connection, instance: InstanceId) -> Result<(), StoreError> {
    for mut value in locals(connection, Some(instance))? {
        value.confirmed = true;
        save_local(connection, &value)?;
    }
    Ok(())
}

impl WorkerJournal {
    pub(crate) fn start_management(&mut self, id: AttemptId) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut local = find_local(&tx, id)?;
        if local.state.terminated() {
            return Err(StoreError::Conflict(
                "terminated management identity cannot launch".into(),
            ));
        }

        if local.started {
            return Ok(());
        }

        local.started = true;
        save_local(&tx, &local)?;
        Ok(tx.commit()?)
    }

    pub(crate) fn management_started(&self, id: AttemptId) -> Result<bool, StoreError> {
        Ok(find_local(&self.connection, id)?.started)
    }

    pub(crate) fn get_management_receipt(
        &self,
        id: AttemptId,
    ) -> Result<Option<cell_protocol::copy::Receipt>, StoreError> {
        Ok(find_local(&self.connection, id)?.receipt)
    }

    pub fn list_management_intents(&self) -> Result<Vec<Intent>, StoreError> {
        Ok(locals(&self.connection, None)?
            .into_iter()
            .map(|local| local.intent)
            .collect())
    }

    pub fn record_management_receipt(
        &mut self,
        id: AttemptId,
        receipt: &cell_protocol::copy::Receipt,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut local = find_local(&tx, id)?;
        Observation {
            id,
            state: State::Terminated {
                error: None,
                receipt: Some(receipt.clone()),
            },
        }
        .validate(&local.intent)?;
        if local.state.terminated() && local.state.receipt() == Some(receipt) {
            return Ok(());
        }

        if local.state.terminated()
            || local
                .receipt
                .as_ref()
                .is_some_and(|original| original != receipt)
        {
            return Err(StoreError::invalid(
                "management receipt is already final or differs",
            ));
        }

        local.receipt = Some(receipt.clone());
        save_local(&tx, &local)?;
        Ok(tx.commit()?)
    }

    pub fn observe_management(&mut self, observation: &Observation) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut local = find_local(&tx, observation.id)?;
        observation.validate(&local.intent)?;
        if !local.state.advances(&observation.state)
            || observation.state.terminated()
                && observation.state.receipt() != local.receipt.as_ref()
        {
            return Err(StoreError::invalid(
                "management fact regresses or changes the saved receipt",
            ));
        }

        if local.state == observation.state {
            return Ok(());
        }

        local.state = observation.state.clone();
        local.confirmed = false;
        save_local(&tx, &local)?;
        let mut parent = super::execution::intent(&tx, local.intent.instance)?;
        parent.observation = super::execution::next(parent.observation)?;
        super::execution::save(&tx, &parent)?;
        Ok(tx.commit()?)
    }

    pub fn management_confirmed(&self, id: AttemptId) -> Result<bool, StoreError> {
        Ok(locals(&self.connection, None)?
            .into_iter()
            .find(|local| local.intent.id == id)
            .is_some_and(|local| local.confirmed && local.state.terminated()))
    }

    pub fn list_management_observations(
        &self,
        instance: InstanceId,
    ) -> Result<Vec<Observation>, StoreError> {
        worker_observations(&self.connection, instance)
    }

    pub fn management_busy(&self, instance: InstanceId) -> Result<bool, StoreError> {
        Ok(locals(&self.connection, Some(instance))?
            .iter()
            .any(|value| !value.state.terminated()))
    }
}
