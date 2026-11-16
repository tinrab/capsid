use std::{collections::HashSet, num::NonZeroU64};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use super::{StoreError, WorkerJournal, agent, node};
use crate::{
    domain::{
        Attempt, AttemptId, CleanupState, DesiredState, Instance, InstanceId, ObservedState,
        WorkerRecord,
    },
    execution::{self, Completion, Delivery, Observation, Receipt},
    logs::RetainedLog,
    ports,
    retention::{COLLECTION_BATCH, HISTORY_CAPACITY},
    versions,
};

const MAX_ACTIVE: i64 = execution::ACTIVE_CAPACITY;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Intent {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    collect: Vec<AttemptId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    collected: Vec<WorkerRecord>,
    instance: Instance,
    command: NonZeroU64,
    pub(crate) observation: NonZeroU64,
    ownership: Option<WorkerRecord>,
    completion: Option<Completion>,
}

pub(crate) fn read(connection: &Connection) -> Result<Option<Receipt>, StoreError> {
    let tables: i64 = connection.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN
            ('execution_head','execution_intents','execution_attempts','execution_outbox','execution_retired_attempts')",
        [], |r| r.get(0),
    )?;
    if tables != 5 {
        return Err(StoreError::Conflict(
            "worker execution projection is incomplete".into(),
        ));
    }

    let (sequence, digest): (i64, Option<String>) = connection.query_row(
        "SELECT sequence,digest FROM execution_head WHERE id=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    match (sequence, digest) {
        (0, None) => Ok(None),
        (sequence, Some(digest)) if sequence > 0 && crate::image::valid_content_id(&digest) => {
            Ok(Some(Receipt {
                sequence: positive(sequence)?,
                digest,
            }))
        }
        _ => Err(StoreError::Conflict(
            "worker execution history is invalid".into(),
        )),
    }
}

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS execution_head(id INTEGER PRIMARY KEY CHECK(id=1),
             sequence INTEGER NOT NULL CHECK(sequence>=0),digest TEXT,
             CHECK((sequence=0 AND digest IS NULL) OR (sequence>0 AND digest IS NOT NULL)));
         INSERT OR IGNORE INTO execution_head VALUES(1,0,NULL);
         CREATE TABLE IF NOT EXISTS execution_intents(instance TEXT PRIMARY KEY,record TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS execution_attempts(attempt TEXT PRIMARY KEY,instance TEXT NOT NULL,record TEXT NOT NULL);
         CREATE INDEX IF NOT EXISTS execution_attempts_instance ON execution_attempts(instance);
         CREATE TABLE IF NOT EXISTS execution_outbox(instance TEXT PRIMARY KEY,record TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS execution_retired_attempts(attempt TEXT PRIMARY KEY,instance TEXT NOT NULL);"
    )?;
    Ok(())
}

fn positive(sequence: i64) -> Result<NonZeroU64, StoreError> {
    u64::try_from(sequence)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or_else(|| StoreError::Corrupt("worker execution sequence"))
}

pub(crate) fn next(sequence: NonZeroU64) -> Result<NonZeroU64, StoreError> {
    sequence
        .get()
        .checked_add(1)
        .filter(|v| *v <= i64::MAX as u64)
        .and_then(NonZeroU64::new)
        .ok_or_else(|| StoreError::Conflict("worker execution sequence exhausted".into()))
}

pub(crate) fn intent(connection: &Connection, id: InstanceId) -> Result<Intent, StoreError> {
    let record: String = connection.query_row(
        "SELECT record FROM execution_intents WHERE instance=?1",
        [id.to_string()],
        |r| r.get(0),
    )?;
    let value: Intent = serde_json::from_str(&record)?;
    if value.instance.id != id {
        return Err(StoreError::Corrupt("worker intent identity"));
    }
    Ok(value)
}

pub(crate) fn save(connection: &Connection, value: &Intent) -> Result<(), StoreError> {
    let id = value.instance.id.to_string();
    connection.execute(
        "INSERT INTO execution_intents VALUES(?1,?2) ON CONFLICT(instance) DO
            UPDATE SET record=excluded.record",
        params![id, serde_json::to_string(value)?],
    )?;
    let observation = Observation {
        management: super::management::worker_observations(connection, value.instance.id)?,
        collected: value.collected.clone(),
        sequence: value.observation,
        command_sequence: value.command,
        instance: value.instance.clone(),
        ownership: value.ownership.clone(),
        completion: value.completion.clone(),
    };
    connection.execute(
        "INSERT INTO execution_outbox VALUES(?1,?2) ON CONFLICT(instance) DO
            UPDATE SET record=excluded.record",
        params![id, serde_json::to_string(&observation)?],
    )?;
    Ok(())
}

fn attempts(connection: &Connection, id: InstanceId) -> Result<Vec<Attempt>, StoreError> {
    connection
        .prepare("SELECT record FROM execution_attempts WHERE instance=?1 ORDER BY attempt")?
        .query_map([id.to_string()], |r| r.get::<_, String>(0))?
        .map(|row| serde_json::from_str(&row?).map_err(StoreError::from))
        .collect()
}

impl WorkerJournal {
    pub fn execution_receipt(&self) -> Result<Option<Receipt>, StoreError> {
        read(&self.connection)
    }

    pub fn accept_execution(&mut self, delivery: &Delivery) -> Result<Receipt, StoreError> {
        let command = &delivery.command;
        let bytes = serde_json::to_vec(command)?;
        let supported = command.protocol == versions::CLUSTER;
        if !supported
            || bytes.len() > execution::MAX_COMMAND_BYTES
            || command.sequence.get() > i64::MAX as u64
        {
            return Err(StoreError::invalid(
                "unsupported or oversized execution command",
            ));
        }

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let cluster = node::read_cluster(&tx)?;
        let (agent, epoch) = agent::read(&tx)?;
        if cluster.as_ref().map(|v| v.0) != Some(delivery.cluster)
            || node::read_identity(&tx)? != delivery.node
            || agent != Some(delivery.agent)
            || epoch != delivery.controller_epoch.get()
        {
            return Err(StoreError::Conflict(
                "execution command does not belong to the current enrolled worker session".into(),
            ));
        }

        let receipt = Receipt {
            sequence: command.sequence,
            digest: format!("{:x}", Sha256::digest(&bytes)),
        };
        let old = read(&tx)?;
        if let Some(old) = &old {
            if old == &receipt {
                return Ok(receipt);
            }
            if receipt.sequence <= old.sequence {
                return Err(StoreError::Conflict(
                    "stale or conflicting execution command".into(),
                ));
            }
        }

        if receipt.sequence.get() != old.map_or(1, |old| old.sequence.get() + 1) {
            return Err(StoreError::Conflict(
                "execution command sequence has a gap".into(),
            ));
        }

        let incoming = &command.instance;
        if incoming.worker.is_some_and(|node| node != delivery.node) {
            return Err(StoreError::Conflict(
                "execution command targets another worker".into(),
            ));
        }

        crate::domain::validate_launch_input(
            &incoming.spec.name,
            &incoming.spec.resources,
            &incoming.spec.argv,
            &incoming.spec.env,
        )?;
        incoming.spec.process.validate()?;
        crate::restart::validate(incoming.spec.restart, incoming.spec.auto_remove)?;
        incoming.spec.validate_storage()?;
        super::volumes::validate_mounts(&tx, incoming, delivery.node)?;
        ports::validate(&incoming.spec.published_ports)?;
        if !crate::image::valid_content_id(&incoming.spec.image)
            || incoming.spec.argv.first().is_none_or(|v| v.is_empty())
        {
            return Err(StoreError::invalid("invalid worker image or executable"));
        }

        let ids: HashSet<_> = command.attempts.iter().map(|a| a.id).collect();
        if command.attempts.len() > HISTORY_CAPACITY + 1
            || ids.len() != command.attempts.len()
            || !ids.contains(&incoming.attempt)
            || command.attempts.iter().any(|a| a.instance != incoming.id)
        {
            return Err(StoreError::Conflict(
                "execution command attempt ownership is incomplete or inconsistent".into(),
            ));
        }

        let granted: HashSet<_> = command.collect.iter().copied().collect();
        if granted.len() != command.collect.len()
            || granted.len() > COLLECTION_BATCH
            || granted.iter().any(|id| {
                !ids.contains(id)
                    || *id == incoming.attempt
                    || Some(*id) == incoming.previous_attempt
            })
        {
            return Err(StoreError::Conflict(
                "collection grant includes a pinned or unknown attempt".into(),
            ));
        }

        let existing: Option<String> = tx
            .query_row(
                "SELECT record FROM execution_intents WHERE instance=?1",
                [incoming.id.to_string()],
                |r| r.get(0),
            )
            .optional()?;
        let previous: Option<Intent> = existing.map(|r| serde_json::from_str(&r)).transpose()?;
        if let Some(old) = &previous {
            if old.instance.worker != incoming.worker
                || old.instance.job_group != incoming.job_group
                || old.instance.spec != incoming.spec
                || old.instance.publisher != incoming.publisher
                || old.instance.creation_input != incoming.creation_input
                || (old.instance.attempt == incoming.attempt
                    && old.instance.startup_workspaces != incoming.startup_workspaces)
                || matches!(old.instance.observed, ObservedState::Removed)
                    && (incoming.attempt != old.instance.attempt
                        || incoming.desired != DesiredState::Absent)
            {
                return Err(StoreError::Conflict(
                    "execution command changes immutable instance ownership".into(),
                ));
            }

            let retained = attempts(&tx, incoming.id)?;
            if old.instance.attempt != incoming.attempt {
                let proof = tx
                    .query_row(
                        "SELECT record FROM attempts WHERE id=?1",
                        [old.instance.attempt.to_string()],
                        |r| r.get::<_, String>(0),
                    )
                    .optional()?;
                let proof: Option<WorkerRecord> =
                    proof.map(|r| serde_json::from_str(&r)).transpose()?;
                // An unknown outcome is fine once termination is confirmed:
                // the controller retries one only under `unless-stopped`.
                if retained.iter().any(|a| a.id == incoming.attempt)
                    || incoming.previous_attempt != Some(old.instance.attempt)
                    || !matches!(
                        old.instance.observed,
                        ObservedState::Stopped { .. }
                            | ObservedState::Failed { .. }
                            | ObservedState::Unknown { .. }
                    )
                    || proof.is_none_or(|p| {
                        p.instance != incoming.id || p.cleanup == CleanupState::Pending
                    })
                {
                    return Err(StoreError::Conflict(
                        "new execution attempt lacks prior termination proof".into(),
                    ));
                }
            } else if incoming.previous_attempt != old.instance.previous_attempt {
                return Err(StoreError::Conflict(
                    "execution command changed the current attempt's disk predecessor".into(),
                ));
            }
            for attempt in retained {
                if !ids.contains(&attempt.id) {
                    let proof: Option<String> = tx
                        .query_row(
                            "SELECT record FROM attempts WHERE id=?1",
                            [attempt.id.to_string()],
                            |r| r.get(0),
                        )
                        .optional()?;
                    let proof: Option<WorkerRecord> =
                        proof.map(|r| serde_json::from_str(&r)).transpose()?;
                    if proof.is_none_or(|p| {
                        p.instance != incoming.id || p.cleanup != CleanupState::ResourcesRemoved
                    }) {
                        return Err(StoreError::Conflict(
                            "command drops an attempt before resource removal".into(),
                        ));
                    }

                    tx.execute(
                        "DELETE FROM execution_attempts WHERE attempt=?1",
                        [attempt.id.to_string()],
                    )?;
                    tx.execute(
                        "INSERT OR IGNORE INTO execution_retired_attempts VALUES(?1,?2)",
                        params![attempt.id.to_string(), incoming.id.to_string()],
                    )?;
                    tx.execute(
                        "DELETE FROM attempts WHERE id=?1 AND
                        json_extract(record,'$.cleanup')='resources_removed'",
                        [attempt.id.to_string()],
                    )?;
                }
            }
        } else {
            let active: i64 = tx.query_row(
                "SELECT count(*) FROM execution_intents WHERE
                json_extract(record,'$.instance.observed.kind')<>'removed'",
                [],
                |r| r.get(0),
            )?;
            if active >= MAX_ACTIVE {
                return Err(StoreError::Busy(
                    "worker accepted instance capacity reached",
                ));
            }
            if incoming.previous_attempt.is_some() || command.attempts.len() != 1 {
                return Err(StoreError::Conflict(
                    "new worker intent cannot adopt an unknown disk or attempt history".into(),
                ));
            }
        }

        super::management::accept(&tx, command)?;
        for attempt in &command.attempts {
            let owner: Option<String> = tx
                .query_row(
                    "SELECT instance FROM execution_attempts WHERE attempt=?1",
                    [attempt.id.to_string()],
                    |r| r.get(0),
                )
                .optional()?;
            if owner
                .as_ref()
                .is_some_and(|id| id != &incoming.id.to_string())
            {
                return Err(StoreError::Conflict(
                    "attempt already belongs to another instance".into(),
                ));
            }

            if owner.is_none()
                && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM attempts WHERE id=?1) OR EXISTS(SELECT 1
                            FROM execution_retired_attempts WHERE attempt=?1) OR EXISTS(SELECT 1
                            FROM execution_management WHERE id=?1)",
                    [attempt.id.to_string()],
                    |r| r.get::<_, bool>(0),
                )?
            {
                return Err(StoreError::Conflict(
                    "execution attempt already has prior worker ownership".into(),
                ));
            }

            tx.execute(
                "INSERT OR IGNORE INTO execution_attempts VALUES(?1,?2,?3)",
                params![
                    attempt.id.to_string(),
                    incoming.id.to_string(),
                    serde_json::to_string(attempt)?
                ],
            )?;
        }

        let mut instance = incoming.clone();
        let same_attempt = previous
            .as_ref()
            .is_some_and(|p| p.instance.attempt == incoming.attempt);
        if let Some(previous) = &previous
            && same_attempt
        {
            instance.observed = previous.instance.observed.clone();
        }

        let value = Intent {
            collect: command.collect.clone(),
            collected: previous
                .as_ref()
                .map(|p| {
                    p.collected
                        .iter()
                        .filter(|r| granted.contains(&r.attempt))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default(),
            instance,
            command: command.sequence,
            observation: previous
                .as_ref()
                .map(|p| next(p.observation))
                .transpose()?
                .unwrap_or(NonZeroU64::MIN),
            ownership: previous.as_ref().and_then(|p| {
                if same_attempt {
                    p.ownership.clone()
                } else {
                    None
                }
            }),
            completion: previous.and_then(|p| if same_attempt { p.completion } else { None }),
        };
        save(&tx, &value)?;
        tx.execute(
            "UPDATE execution_head SET sequence=?1,digest=?2 WHERE id=1",
            params![
                i64::try_from(receipt.sequence.get())
                    .map_err(|_| StoreError::Corrupt("worker execution sequence"))?,
                receipt.digest
            ],
        )?;
        tx.commit()?;
        Ok(receipt)
    }

    pub fn execution_instances(&self) -> Result<Vec<Instance>, StoreError> {
        self.connection
            .prepare("SELECT record FROM execution_intents ORDER BY instance")?
            .query_map([], |r| r.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str::<Intent>(&row?)?.instance))
            .collect()
    }

    pub fn execution_instance(&self, id: InstanceId) -> Result<Instance, StoreError> {
        Ok(intent(&self.connection, id)?.instance)
    }

    pub(crate) fn accepted_execution_command(
        &self,
        instance: &Instance,
    ) -> Result<NonZeroU64, StoreError> {
        let accepted = intent(&self.connection, instance.id)?;
        if accepted.instance.attempt != instance.attempt
            || accepted.instance.spec != instance.spec
            || accepted.instance.worker != instance.worker
            || accepted.instance.desired != DesiredState::Running
        {
            return Err(StoreError::Busy(
                "secret request no longer matches accepted worker intent",
            ));
        }
        Ok(accepted.command)
    }

    pub fn execution_attempts(&self, id: InstanceId) -> Result<Vec<Attempt>, StoreError> {
        attempts(&self.connection, id)
    }

    pub(crate) fn execution_collections(
        &self,
        after: Option<InstanceId>,
    ) -> Result<Vec<Attempt>, StoreError> {
        let mut query = self.connection.prepare(
            "SELECT record FROM execution_intents WHERE
            json_array_length(record,'$.collect')>0 ORDER BY instance<=?1,instance
            LIMIT ?2",
        )?;
        let records = query.query_map(
            params![
                after.map(|id| id.to_string()).unwrap_or_default(),
                COLLECTION_BATCH as i64
            ],
            |r| r.get::<_, String>(0),
        )?;
        let mut pending = Vec::new();
        for row in records {
            let value: Intent = serde_json::from_str(&row?)?;
            for attempt in attempts(&self.connection, value.instance.id)? {
                if value.collect.contains(&attempt.id)
                    && !value.collected.iter().any(|r| r.attempt == attempt.id)
                    && attempt.id != value.instance.attempt
                    && Some(attempt.id) != value.instance.previous_attempt
                {
                    pending.push(attempt);
                    if pending.len() == COLLECTION_BATCH {
                        return Ok(pending);
                    }
                }
            }
        }
        Ok(pending)
    }

    pub(crate) fn collected_execution(&mut self, record: &WorkerRecord) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = intent(&tx, record.instance)?;
        if !value.collect.contains(&record.attempt) {
            return Ok(());
        }

        if record.cleanup != CleanupState::ResourcesRemoved
            || record.attempt == value.instance.attempt
            || Some(record.attempt) == value.instance.previous_attempt
        {
            return Err(StoreError::Conflict(
                "cleanup receipt targets a pinned or unremoved attempt".into(),
            ));
        }

        let proof: String = tx.query_row(
            "SELECT record FROM attempts WHERE id=?1",
            [record.attempt.to_string()],
            |r| r.get(0),
        )?;
        let proof: WorkerRecord = serde_json::from_str(&proof)?;
        if proof.instance != record.instance || proof.cleanup != CleanupState::ResourcesRemoved {
            return Err(StoreError::Conflict(
                "cleanup has no durable local removal proof".into(),
            ));
        }

        if value.collected.iter().any(|r| r.attempt == record.attempt) {
            return Ok(());
        }

        value.collected.push(proof);
        value.observation = next(value.observation)?;
        save(&tx, &value)?;
        Ok(tx.commit()?)
    }

    pub(crate) fn observe_execution(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        state: ObservedState,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = intent(&tx, id)?;
        if value.instance.observed == state
            || !crate::domain::accepts_observation(&value.instance, attempt, &state)
        {
            return Ok(());
        }

        value.instance.observed = state.clone();
        value.observation = next(value.observation)?;
        save(&tx, &value)?;
        let record = Attempt {
            id: attempt,
            instance: id,
            observed: state,
        };
        tx.execute(
            "UPDATE execution_attempts SET record=?1 WHERE attempt=?2 AND instance=?3",
            params![
                serde_json::to_string(&record)?,
                attempt.to_string(),
                id.to_string()
            ],
        )?;
        Ok(tx.commit()?)
    }

    pub fn execution_observations(&self) -> Result<Vec<Observation>, StoreError> {
        self.connection
            .prepare("SELECT record FROM execution_outbox ORDER BY instance")?
            .query_map([], |r| r.get::<_, String>(0))?
            .map(|r| serde_json::from_str(&r?).map_err(StoreError::from))
            .collect()
    }

    pub fn acknowledge_execution(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        sequence: NonZeroU64,
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = intent(&tx, id)?;
        if value.instance.attempt != attempt || value.observation != sequence {
            return Ok(false);
        }

        let changed = tx.execute(
            "DELETE FROM execution_outbox WHERE instance=?1",
            [id.to_string()],
        )?;
        if changed != 0 {
            super::management::confirmed(&tx, id)?;
        }

        if value.instance.observed == ObservedState::Removed {
            value.completion = None;
            tx.execute(
                "UPDATE execution_intents SET record=?1 WHERE instance=?2",
                params![serde_json::to_string(&value)?, id.to_string()],
            )?;
        }

        tx.commit()?;
        Ok(changed != 0)
    }

    pub(crate) fn complete_execution(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> Result<(), StoreError> {
        application.validate()?;
        serial.validate()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = intent(&tx, id)?;
        if value.instance.attempt != attempt
            || !(value.instance.spec.auto_remove || value.instance.worker.is_some())
            || !matches!(
                value.instance.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            )
        {
            return Ok(());
        }

        let completion = Completion {
            application: application.clone(),
            serial: serial.clone(),
        };
        if value.completion.as_ref().is_some_and(|old| {
            old.application == completion.application && old.serial == completion.serial
        }) {
            return Ok(());
        }

        value.completion = Some(completion);
        value.observation = next(value.observation)?;
        save(&tx, &value)?;
        Ok(tx.commit()?)
    }

    pub fn check_execution_history(&self) -> Result<(), StoreError> {
        for record in self.list()? {
            if record.cleanup == CleanupState::ResourcesRemoved {
                continue;
            }

            let owner: Option<String> = self
                .connection
                .query_row(
                    "SELECT instance FROM execution_attempts WHERE attempt=?1",
                    [record.attempt.to_string()],
                    |r| r.get(0),
                )
                .optional()?;
            if owner != Some(record.instance.to_string()) {
                return Err(StoreError::Conflict(
                    "unrecognized worker execution; restore accepted intent before starting this agent".into(),
                ));
            }
        }
        Ok(())
    }
}

pub(crate) fn ownership_changed(
    connection: &Connection,
    record: &WorkerRecord,
) -> Result<(), StoreError> {
    let row: Option<String> = connection
        .query_row(
            "SELECT record FROM execution_intents WHERE instance=?1",
            [record.instance.to_string()],
            |r| r.get(0),
        )
        .optional()?;
    let Some(row) = row else { return Ok(()) };
    let mut value: Intent = serde_json::from_str(&row)?;
    if value.instance.attempt == record.attempt && value.ownership.as_ref() != Some(record) {
        value.ownership = Some(record.clone());
        value.observation = next(value.observation)?;
        save(connection, &value)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
