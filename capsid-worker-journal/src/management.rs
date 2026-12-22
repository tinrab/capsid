use std::collections::HashSet;

use capsid_database::{Resource, Result, StoreError, records, sql::Transactions};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, Validate,
    execution::Command,
    management::{self as protocol, Intent, Observation, State},
    worker::CleanupState,
};
use capsid_protocol::copy::Receipt;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    WorkerJournal,
    execution::{self, find_intent},
    get_attempt, retire_attempt,
};

const HAS_WORKER_TABLES: &str = "
    SELECT EXISTS(
        SELECT 1 FROM sqlite_schema WHERE name = 'execution_management' AND type = 'table'
    )";

const HAS_INVALID_OWNERSHIP: &str = "
    SELECT EXISTS(
        SELECT 1 FROM execution_management
        WHERE json_type(record, '$.started') IS NULL
        OR json_type(record, '$.started') NOT IN ('true', 'false')
    )";

const LIST_LOCALS: &str = "
    SELECT record FROM execution_management WHERE ?1 IS NULL OR instance = ?1 ORDER BY rowid";

const LOCAL_BY_ID: &str = "SELECT record FROM execution_management WHERE id = ?1";

const DELETE_LOCAL: &str = "DELETE FROM execution_management WHERE id = ?1";

const PUT_LOCAL: &str = "
    INSERT INTO execution_management (id, instance, record) VALUES (?1, ?2, ?3)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const HAS_ATTEMPT_COLLISION: &str = "
    SELECT EXISTS(SELECT 1 FROM execution_attempts WHERE attempt = ?1)
    OR EXISTS(SELECT 1 FROM attempts WHERE id = ?1)
    OR EXISTS(SELECT 1 FROM execution_retired_attempts WHERE attempt = ?1)
    OR EXISTS(SELECT 1 FROM execution_management WHERE id = ?1)";

pub(crate) fn check_worker_tables(connection: &Connection) -> Result<()> {
    if !records::exists(connection, HAS_WORKER_TABLES, [])? {
        return Err(StoreError::corrupt(
            "worker management projection is missing",
        ));
    }

    if records::exists(connection, HAS_INVALID_OWNERSHIP, [])? {
        return Err(StoreError::corrupt(
            "worker management launch ownership is missing or invalid",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Local {
    intent: Intent,

    state: State,

    receipt: Option<Receipt>,

    confirmed: bool,

    started: bool,
}

fn list_locals(connection: &Connection, instance: Option<InstanceId>) -> Result<Vec<Local>> {
    records::list(connection, LIST_LOCALS, [instance])
}

fn get_local(connection: &Connection, id: AttemptId) -> Result<Option<Local>> {
    records::get(connection, LOCAL_BY_ID, [id])
}

fn find_local(connection: &Connection, id: AttemptId) -> Result<Local> {
    get_local(connection, id)?
        .ok_or_else(|| StoreError::missing(Resource::ManagementIntent, id.to_string()))
}

fn save_local(connection: &Connection, value: &Local) -> Result<()> {
    records::execute(
        connection,
        PUT_LOCAL,
        params![
            value.intent.id,
            value.intent.instance,
            records::encode(value)?
        ],
    )?;
    Ok(())
}

pub(crate) fn list_observations(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Vec<Observation>> {
    Ok(list_locals(connection, Some(instance))?
        .into_iter()
        .map(|value| Observation {
            id: value.intent.id,
            state: value.state,
        })
        .collect())
}

pub(crate) fn accept(connection: &Connection, command: &Command) -> Result<()> {
    let parent = &command.instance;
    let previous = list_locals(connection, Some(parent.id))?;
    if command.management.len() > protocol::MAX_JOBS {
        return Err(StoreError::invalid("too many management intents"));
    }

    let mut ids = HashSet::new();
    for incoming in &command.management {
        incoming.validate()?;
        if incoming.instance != parent.id || !ids.insert(incoming.id) {
            return Err(StoreError::invalid(
                "management grant has duplicate or foreign ownership",
            ));
        }
        match previous.iter().find(|old| old.intent.id == incoming.id) {
            Some(old) => check_continued(old, incoming, parent)?,
            None => check_granted(connection, command, incoming)?,
        }
    }

    check_capacity(connection, command, &previous, &ids)?;
    for old in previous.iter().filter(|old| !ids.contains(&old.intent.id)) {
        retire(connection, old, parent.id)?;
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

fn check_continued(old: &Local, incoming: &Intent, parent: &Instance) -> Result<()> {
    if !old.intent.accepts(incoming) {
        return Err(StoreError::conflict(
            "management grant changed immutable identity or reopened",
        ));
    }

    if !old.state.terminated()
        && (parent.desired != DesiredState::Stopped || parent.attempt != incoming.source_attempt)
    {
        return Err(StoreError::conflict(
            "application command conflicts with an active management owner",
        ));
    }
    Ok(())
}

fn check_granted(connection: &Connection, command: &Command, incoming: &Intent) -> Result<()> {
    let parent = &command.instance;
    let collision = records::exists(connection, HAS_ATTEMPT_COLLISION, [incoming.id])?;
    let proof = get_attempt(connection, incoming.source_attempt)?;
    if collision
        || command
            .attempts
            .iter()
            .any(|attempt| attempt.id == incoming.id)
        || parent.desired != DesiredState::Stopped
        || parent.attempt != incoming.source_attempt
        || !parent.observed.ended()
        || proof.is_none_or(|proof| {
            proof.instance != parent.id || proof.cleanup == CleanupState::Pending
        })
    {
        return Err(StoreError::conflict(
            "management grant lacks exclusive stopped application ownership",
        ));
    }
    Ok(())
}

fn check_capacity(
    connection: &Connection,
    command: &Command,
    previous: &[Local],
    ids: &HashSet<AttemptId>,
) -> Result<()> {
    let dropped = previous
        .iter()
        .filter(|old| !ids.contains(&old.intent.id))
        .count();
    let added = command
        .management
        .iter()
        .filter(|incoming| !previous.iter().any(|old| old.intent.id == incoming.id))
        .count();
    if list_locals(connection, None)?
        .len()
        .saturating_sub(dropped)
        .saturating_add(added)
        > protocol::MAX_JOBS
    {
        return Err(StoreError::busy("worker management capacity is full"));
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
        return Err(StoreError::conflict(
            "instance has more than one active management owner",
        ));
    }
    Ok(())
}

fn retire(connection: &Connection, old: &Local, parent: InstanceId) -> Result<()> {
    if !old.state.released() || !old.confirmed {
        return Err(StoreError::conflict(
            "command drops management ownership before acknowledged scratch release",
        ));
    }

    retire_attempt(connection, old.intent.id, parent)?;
    records::execute(connection, DELETE_LOCAL, [old.intent.id])?;
    Ok(())
}

pub(crate) fn confirm(connection: &Connection, instance: InstanceId) -> Result<()> {
    for mut value in list_locals(connection, Some(instance))? {
        value.confirmed = true;
        save_local(connection, &value)?;
    }
    Ok(())
}

impl WorkerJournal {
    pub fn start_management(&mut self, id: AttemptId) -> Result<()> {
        let tx = self.connection.write()?;
        let mut local = find_local(&tx, id)?;
        if local.state.terminated() {
            return Err(StoreError::conflict(
                "terminated management identity cannot launch",
            ));
        }

        if local.started {
            return Ok(());
        }

        local.started = true;
        save_local(&tx, &local)?;
        Ok(tx.commit()?)
    }

    pub fn management_started(&self, id: AttemptId) -> Result<bool> {
        Ok(find_local(&self.connection, id)?.started)
    }

    pub fn get_management_receipt(&self, id: AttemptId) -> Result<Option<Receipt>> {
        Ok(find_local(&self.connection, id)?.receipt)
    }

    pub fn get_management_intent(&self, id: AttemptId) -> Result<Option<Intent>> {
        Ok(get_local(&self.connection, id)?.map(|local| local.intent))
    }

    pub fn list_management_intents(&self) -> Result<Vec<Intent>> {
        Ok(list_locals(&self.connection, None)?
            .into_iter()
            .map(|local| local.intent)
            .collect())
    }

    pub fn record_management_receipt(&mut self, id: AttemptId, receipt: &Receipt) -> Result<()> {
        let tx = self.connection.write()?;
        let mut local = find_local(&tx, id)?;
        Observation {
            id,
            state: State::Terminated {
                error: None,
                receipt: Some(receipt.clone()),
            },
        }
        .check(&local.intent)?;
        if local.state.terminated() && local.state.receipt() == Some(receipt) {
            return Ok(());
        }

        if local.state.terminated()
            || local
                .receipt
                .as_ref()
                .is_some_and(|original| original != receipt)
        {
            return Err(StoreError::conflict(
                "management receipt is already final or differs",
            ));
        }

        local.receipt = Some(receipt.clone());
        save_local(&tx, &local)?;
        Ok(tx.commit()?)
    }

    pub fn observe_management(&mut self, observation: &Observation) -> Result<()> {
        let tx = self.connection.write()?;
        let mut local = find_local(&tx, observation.id)?;
        observation.check(&local.intent)?;
        if !local.state.advances(&observation.state)
            || observation.state.terminated()
                && observation.state.receipt() != local.receipt.as_ref()
        {
            return Err(StoreError::conflict(
                "management fact regresses or changes the saved receipt",
            ));
        }

        if local.state == observation.state {
            return Ok(());
        }

        local.state = observation.state.clone();
        local.confirmed = false;
        save_local(&tx, &local)?;
        let mut parent = find_intent(&tx, local.intent.instance)?;
        execution::save_changed(&tx, &mut parent)?;
        Ok(tx.commit()?)
    }

    pub fn management_confirmed(&self, id: AttemptId) -> Result<bool> {
        Ok(get_local(&self.connection, id)?
            .is_some_and(|local| local.confirmed && local.state.terminated()))
    }

    pub fn list_management_observations(&self, instance: InstanceId) -> Result<Vec<Observation>> {
        list_observations(&self.connection, instance)
    }

    pub fn management_busy(&self, instance: InstanceId) -> Result<bool> {
        Ok(list_locals(&self.connection, Some(instance))?
            .iter()
            .any(|value| !value.state.terminated()))
    }
}
