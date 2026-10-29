//! Accepted worker intent and observations share the existing execution journal.

use std::{collections::HashSet, io, num::NonZeroU64};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use super::{StoreError, WorkerJournal, agent, node};
use crate::{
    domain::{Attempt, AttemptId, CleanupState, Instance, InstanceId, ObservedState},
    execution::{self, Completion, Delivery, Observation, Receipt},
    logs::RetainedLog,
};

const SCHEMA: u32 = 14;
const MAX_ACTIVE: i64 = execution::ACTIVE_CAPACITY;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Intent {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    collect: Vec<AttemptId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    collected: Vec<crate::domain::WorkerRecord>,
    instance: Instance,
    command: NonZeroU64,
    pub(super) observation: NonZeroU64,
    ownership: Option<crate::domain::WorkerRecord>,
    completion: Option<Completion>,
}

fn conflict(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::AlreadyExists, reason)
}

pub(super) fn read(connection: &Connection) -> Result<Option<Receipt>, StoreError> {
    let version: u32 = connection.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='execution_head' AND type='table')",
        [],
        |r| r.get(0),
    )?;
    if !exists && version < SCHEMA {
        return Ok(None);
    }
    if !exists {
        return Err(StoreError::Conflict(
            "worker execution history is missing".into(),
        ));
    }
    let tables: i64 = connection.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('execution_head','execution_intents','execution_attempts','execution_outbox')",
        [], |r| r.get(0),
    )?;
    let retired: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='execution_retired_attempts')",[],|r|r.get(0))?;
    if tables != 4 || version >= 18 && !retired {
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

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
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

fn positive(sequence: i64) -> io::Result<NonZeroU64> {
    u64::try_from(sequence)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or_else(|| io::Error::other("invalid worker execution sequence"))
}

pub(super) fn next(sequence: NonZeroU64) -> io::Result<NonZeroU64> {
    sequence
        .get()
        .checked_add(1)
        .filter(|v| *v <= i64::MAX as u64)
        .and_then(NonZeroU64::new)
        .ok_or_else(|| io::Error::other("worker execution sequence exhausted"))
}

pub(super) fn intent(connection: &Connection, id: InstanceId) -> io::Result<Intent> {
    let record: String = connection
        .query_row(
            "SELECT record FROM execution_intents WHERE instance=?1",
            [id.to_string()],
            |r| r.get(0),
        )
        .map_err(io::Error::other)?;
    let value: Intent = serde_json::from_str(&record)?;
    if value.instance.id != id {
        return Err(io::Error::other("worker intent identity mismatch"));
    }
    Ok(value)
}

pub(super) fn save(connection: &Connection, value: &Intent) -> io::Result<()> {
    let id = value.instance.id.to_string();
    connection.execute(
        "INSERT INTO execution_intents VALUES(?1,?2) ON CONFLICT(instance) DO UPDATE SET record=excluded.record",
        params![id, serde_json::to_string(value)?],
    ).map_err(io::Error::other)?;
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
        "INSERT INTO execution_outbox VALUES(?1,?2) ON CONFLICT(instance) DO UPDATE SET record=excluded.record",
        params![id, serde_json::to_string(&observation)?],
    ).map_err(io::Error::other)?;
    Ok(())
}

fn attempts(connection: &Connection, id: InstanceId) -> io::Result<Vec<Attempt>> {
    connection
        .prepare("SELECT record FROM execution_attempts WHERE instance=?1 ORDER BY attempt")
        .map_err(io::Error::other)?
        .query_map([id.to_string()], |r| r.get::<_, String>(0))
        .map_err(io::Error::other)?
        .map(|row| serde_json::from_str(&row.map_err(io::Error::other)?).map_err(io::Error::from))
        .collect()
}

impl WorkerJournal {
    /// Last durable execution acknowledgement. Callers must authenticate the
    /// controller before supplying a delivery to `accept_execution`.
    pub fn execution_receipt(&self) -> io::Result<Option<Receipt>> {
        read(&self.connection).map_err(io::Error::other)
    }

    /// Accept ordered controller intent before acknowledging or executing it.
    /// Session identities must match this journal's enrolled, current incarnation.
    pub fn accept_execution(&mut self, delivery: &Delivery) -> io::Result<Receipt> {
        let command = &delivery.command;
        let bytes = serde_json::to_vec(command)?;
        // A retained v1 payload must keep its original receipt across upgrade.
        // Group ownership requires v2 and cannot be introduced by a v1 command.
        // Restricted selections require v5, including on otherwise retained input.
        let retained = command.protocol == 4
            || command.protocol == 3 && command.instance.spec.workspaces.is_empty()
            || command.instance.spec.workspaces.is_empty()
                && command.instance.startup_workspaces.is_empty()
                && (command.protocol == 2
                    || command.protocol == 1 && command.instance.job_group.is_none());
        let supported = command.protocol == execution::VERSION
            || matches!(command.protocol, 5 | 6)
            || retained
                && !matches!(
                    command.instance.spec.egress,
                    crate::egress::EgressPolicy::Restricted(_)
                );
        if !supported
            || bytes.len() > execution::MAX_COMMAND_BYTES
            || command.sequence.get() > i64::MAX as u64
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unsupported or oversized execution command",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let cluster = node::read_cluster(&tx).map_err(io::Error::other)?;
        let (agent, epoch) = agent::read(&tx).map_err(io::Error::other)?;
        if cluster.as_ref().map(|v| v.0) != Some(delivery.cluster)
            || node::read_identity(&tx).map_err(io::Error::other)? != Some(delivery.node)
            || agent != Some(delivery.agent)
            || epoch != delivery.controller_epoch.get()
        {
            return Err(conflict(
                "execution command does not belong to the current enrolled worker session",
            ));
        }
        let receipt = Receipt {
            sequence: command.sequence,
            digest: format!("{:x}", Sha256::digest(&bytes)),
        };
        let old = read(&tx).map_err(io::Error::other)?;
        if let Some(old) = &old {
            if old == &receipt {
                return Ok(receipt);
            }
            if receipt.sequence <= old.sequence {
                return Err(conflict("stale or conflicting execution command"));
            }
        }
        if receipt.sequence.get() != old.map_or(1, |old| old.sequence.get() + 1) {
            return Err(conflict("execution command sequence has a gap"));
        }
        let incoming = &command.instance;
        if incoming.worker.is_some_and(|node| node != delivery.node) {
            return Err(conflict("execution command targets another worker"));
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
        crate::ports::validate(&incoming.spec.published_ports)?;
        if !crate::image::valid_content_id(&incoming.spec.image)
            || incoming.spec.argv.first().is_none_or(|v| v.is_empty())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid worker image or executable",
            ));
        }
        let ids: HashSet<_> = command.attempts.iter().map(|a| a.id).collect();
        if command.attempts.len() > crate::retention::HISTORY_CAPACITY + 1
            || ids.len() != command.attempts.len()
            || !ids.contains(&incoming.attempt)
            || command.attempts.iter().any(|a| a.instance != incoming.id)
        {
            return Err(conflict(
                "execution command attempt ownership is incomplete or inconsistent",
            ));
        }
        let granted: HashSet<_> = command.collect.iter().copied().collect();
        if granted.len() != command.collect.len()
            || granted.len() > crate::retention::COLLECTION_BATCH
            || granted.iter().any(|id| {
                !ids.contains(id)
                    || *id == incoming.attempt
                    || Some(*id) == incoming.previous_attempt
            })
        {
            return Err(conflict(
                "collection grant includes a pinned or unknown attempt",
            ));
        }
        let existing: Option<String> = tx
            .query_row(
                "SELECT record FROM execution_intents WHERE instance=?1",
                [incoming.id.to_string()],
                |r| r.get(0),
            )
            .optional()
            .map_err(io::Error::other)?;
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
                        || incoming.desired != crate::domain::DesiredState::Absent)
            {
                return Err(conflict(
                    "execution command changes immutable instance ownership",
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
                    .optional()
                    .map_err(io::Error::other)?;
                let proof: Option<crate::domain::WorkerRecord> =
                    proof.map(|r| serde_json::from_str(&r)).transpose()?;
                if retained.iter().any(|a| a.id == incoming.attempt)
                    || incoming.previous_attempt != Some(old.instance.attempt)
                    || !matches!(
                        old.instance.observed,
                        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                    )
                    || proof.is_none_or(|p| {
                        p.instance != incoming.id || p.cleanup == CleanupState::Pending
                    })
                {
                    return Err(conflict(
                        "new execution attempt lacks prior termination proof",
                    ));
                }
            } else if incoming.previous_attempt != old.instance.previous_attempt {
                return Err(conflict(
                    "execution command changed the current attempt's disk predecessor",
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
                        .optional()
                        .map_err(io::Error::other)?;
                    let proof: Option<crate::domain::WorkerRecord> =
                        proof.map(|r| serde_json::from_str(&r)).transpose()?;
                    if proof.is_none_or(|p| {
                        p.instance != incoming.id || p.cleanup != CleanupState::ResourcesRemoved
                    }) {
                        return Err(conflict("command drops an attempt before resource removal"));
                    }
                    tx.execute(
                        "DELETE FROM execution_attempts WHERE attempt=?1",
                        [attempt.id.to_string()],
                    )
                    .map_err(io::Error::other)?;
                    tx.execute(
                        "INSERT OR IGNORE INTO execution_retired_attempts VALUES(?1,?2)",
                        params![attempt.id.to_string(), incoming.id.to_string()],
                    )
                    .map_err(io::Error::other)?;
                    tx.execute("DELETE FROM attempts WHERE id=?1 AND json_extract(record,'$.cleanup')='resources_removed'",[attempt.id.to_string()]).map_err(io::Error::other)?;
                }
            }
        } else {
            let active: i64 = tx.query_row("SELECT count(*) FROM execution_intents WHERE json_extract(record,'$.instance.observed.kind')<>'removed'", [], |r| r.get(0)).map_err(io::Error::other)?;
            if active >= MAX_ACTIVE {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "worker accepted instance capacity reached",
                ));
            }
            if incoming.previous_attempt.is_some() || command.attempts.len() != 1 {
                return Err(conflict(
                    "new worker intent cannot adopt an unknown disk or attempt history",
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
                .optional()
                .map_err(io::Error::other)?;
            if owner
                .as_ref()
                .is_some_and(|id| id != &incoming.id.to_string())
            {
                return Err(conflict("attempt already belongs to another instance"));
            }
            if owner.is_none()
                && tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM attempts WHERE id=?1) OR EXISTS(SELECT 1 FROM execution_retired_attempts WHERE attempt=?1) OR EXISTS(SELECT 1 FROM execution_management WHERE id=?1)",
                        [attempt.id.to_string()],
                        |r| r.get::<_, bool>(0),
                    )
                    .map_err(io::Error::other)?
            {
                return Err(conflict(
                    "execution attempt already has prior worker ownership",
                ));
            }
            tx.execute(
                "INSERT OR IGNORE INTO execution_attempts VALUES(?1,?2,?3)",
                params![
                    attempt.id.to_string(),
                    incoming.id.to_string(),
                    serde_json::to_string(attempt)?
                ],
            )
            .map_err(io::Error::other)?;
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
                i64::try_from(receipt.sequence.get()).map_err(io::Error::other)?,
                receipt.digest
            ],
        )
        .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)?;
        Ok(receipt)
    }

    /// Inspect the accepted worker projection without creating a controller DB.
    pub fn execution_instances(&self) -> io::Result<Vec<Instance>> {
        self.connection
            .prepare("SELECT record FROM execution_intents ORDER BY instance")
            .map_err(io::Error::other)?
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(io::Error::other)?
            .map(|row| {
                Ok(serde_json::from_str::<Intent>(&row.map_err(io::Error::other)?)?.instance)
            })
            .collect()
    }

    /// Inspect current accepted intent by immutable instance identity.
    pub fn execution_instance(&self, id: InstanceId) -> io::Result<Instance> {
        Ok(intent(&self.connection, id)?.instance)
    }

    pub(crate) fn accepted_execution_command(&self, instance: &Instance) -> io::Result<NonZeroU64> {
        let accepted = intent(&self.connection, instance.id)?;
        if accepted.instance.attempt != instance.attempt
            || accepted.instance.spec != instance.spec
            || accepted.instance.worker != instance.worker
            || accepted.instance.desired != crate::domain::DesiredState::Running
        {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "secret request no longer matches accepted worker intent",
            ));
        }
        Ok(accepted.command)
    }

    /// Retained accepted attempts, used before deleting any owned files.
    pub fn execution_attempts(&self, id: InstanceId) -> io::Result<Vec<Attempt>> {
        attempts(&self.connection, id)
    }

    pub(crate) fn execution_collections(
        &self,
        after: Option<InstanceId>,
    ) -> io::Result<Vec<Attempt>> {
        let mut query=self.connection.prepare("SELECT record FROM execution_intents WHERE json_array_length(record,'$.collect')>0 ORDER BY instance<=?1,instance LIMIT ?2").map_err(io::Error::other)?;
        let records = query
            .query_map(
                params![
                    after.map(|id| id.to_string()).unwrap_or_default(),
                    crate::retention::COLLECTION_BATCH as i64
                ],
                |r| r.get::<_, String>(0),
            )
            .map_err(io::Error::other)?;
        let mut pending = Vec::new();
        for row in records {
            let value: Intent = serde_json::from_str(&row.map_err(io::Error::other)?)?;
            for attempt in attempts(&self.connection, value.instance.id)? {
                if value.collect.contains(&attempt.id)
                    && !value.collected.iter().any(|r| r.attempt == attempt.id)
                    && attempt.id != value.instance.attempt
                    && Some(attempt.id) != value.instance.previous_attempt
                {
                    pending.push(attempt);
                    if pending.len() == crate::retention::COLLECTION_BATCH {
                        return Ok(pending);
                    }
                }
            }
        }
        Ok(pending)
    }

    pub(crate) fn collected_execution(
        &mut self,
        record: &crate::domain::WorkerRecord,
    ) -> io::Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let mut value = intent(&tx, record.instance)?;
        if !value.collect.contains(&record.attempt) {
            return Ok(());
        }
        if record.cleanup != CleanupState::ResourcesRemoved
            || record.attempt == value.instance.attempt
            || Some(record.attempt) == value.instance.previous_attempt
        {
            return Err(conflict(
                "cleanup receipt targets a pinned or unremoved attempt",
            ));
        }
        let proof: String = tx
            .query_row(
                "SELECT record FROM attempts WHERE id=?1",
                [record.attempt.to_string()],
                |r| r.get(0),
            )
            .map_err(io::Error::other)?;
        let proof: crate::domain::WorkerRecord = serde_json::from_str(&proof)?;
        if proof.instance != record.instance || proof.cleanup != CleanupState::ResourcesRemoved {
            return Err(conflict("cleanup has no durable local removal proof"));
        }
        if value.collected.iter().any(|r| r.attempt == record.attempt) {
            return Ok(());
        }
        value.collected.push(proof);
        value.observation = next(value.observation)?;
        save(&tx, &value)?;
        tx.commit().map_err(io::Error::other)
    }

    /// Persist a monotonic runtime fact without granting new desired state.
    pub(crate) fn observe_execution(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        state: ObservedState,
    ) -> io::Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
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
        )
        .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)
    }

    /// Unacknowledged cumulative observations. A sender freezes one value while
    /// retrying; acknowledging it cannot discard a later saved observation.
    pub fn execution_observations(&self) -> io::Result<Vec<Observation>> {
        self.connection
            .prepare("SELECT record FROM execution_outbox ORDER BY instance")
            .map_err(io::Error::other)?
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(io::Error::other)?
            .map(|r| serde_json::from_str(&r.map_err(io::Error::other)?).map_err(io::Error::from))
            .collect()
    }

    /// Drop only the exact acknowledged observation; stale acknowledgements are harmless.
    pub fn acknowledge_execution(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        sequence: NonZeroU64,
    ) -> io::Result<bool> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let mut value = intent(&tx, id)?;
        if value.instance.attempt != attempt || value.observation != sequence {
            return Ok(false);
        }
        let changed = tx
            .execute(
                "DELETE FROM execution_outbox WHERE instance=?1",
                [id.to_string()],
            )
            .map_err(io::Error::other)?;
        if changed != 0 {
            super::management::confirmed(&tx, id)?;
        }
        if value.instance.observed == ObservedState::Removed {
            value.completion = None;
            tx.execute(
                "UPDATE execution_intents SET record=?1 WHERE instance=?2",
                params![serde_json::to_string(&value)?, id.to_string()],
            )
            .map_err(io::Error::other)?;
        }
        tx.commit().map_err(io::Error::other)?;
        Ok(changed != 0)
    }

    pub(crate) fn complete_execution(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> io::Result<()> {
        application.validate()?;
        serial.validate()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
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
        tx.commit().map_err(io::Error::other)
    }

    /// Refuse startup if existing execution has no accepted local owner.
    pub fn check_execution_history(&self) -> io::Result<()> {
        for record in self.list().map_err(io::Error::other)? {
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
                .optional()
                .map_err(io::Error::other)?;
            if owner != Some(record.instance.to_string()) {
                return Err(io::Error::other(
                    "unrecognized worker execution; restore accepted intent before starting this agent",
                ));
            }
        }
        Ok(())
    }
}

pub(super) fn ownership_changed(
    connection: &Connection,
    record: &crate::domain::WorkerRecord,
) -> io::Result<()> {
    let row: Option<String> = connection
        .query_row(
            "SELECT record FROM execution_intents WHERE instance=?1",
            [record.instance.to_string()],
            |r| r.get(0),
        )
        .optional()
        .map_err(io::Error::other)?;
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
