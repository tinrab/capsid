use std::{collections::HashSet, num::NonZeroU64};

use capsid_model::{
    Attempt, AttemptId, DesiredState, Instance, InstanceId, ObservedState,
    checkpoint::{Checkpoint, Export, RestoreSource, State},
    execution::{self, Completion, Delivery, Observation, Receipt},
    logs::RetainedLog,
    template::Template,
    versions,
    worker::{CleanupState, WorkerRecord},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, OptionalExtension, params};

use crate::worker::{StoreError, Transactions, WorkerJournal, agent, records};
use crate::worker::{COLLECTION_BATCH, HISTORY_CAPACITY};

const PROJECTION_TABLES: &str = "
    SELECT COUNT(*) FROM sqlite_schema
    WHERE type = 'table' AND name IN (
        'execution_head',
        'execution_intents',
        'execution_attempts',
        'execution_outbox',
        'execution_retired_attempts'
    )";

const SAVE_INTENT: &str = "
    INSERT INTO execution_intents VALUES (?1, ?2)
    ON CONFLICT(instance) DO UPDATE SET record = excluded.record";

const SAVE_OUTBOX: &str = "
    INSERT INTO execution_outbox VALUES (?1, ?2)
    ON CONFLICT(instance) DO UPDATE SET record = excluded.record";

const FORGET_REMOVED: &str = "
    DELETE FROM attempts
    WHERE id = ?1 AND json_extract(record, '$.cleanup') = 'resources_removed'";

const ACTIVE_INTENTS: &str = "
    SELECT COUNT(*) FROM execution_intents
    WHERE json_extract(record, '$.instance.observed.kind') <> 'removed'";

const PRIOR_OWNERSHIP: &str = "
    SELECT EXISTS(SELECT 1 FROM attempts WHERE id = ?1)
    OR EXISTS(SELECT 1 FROM execution_retired_attempts WHERE attempt = ?1)
    OR EXISTS(SELECT 1 FROM execution_management WHERE id = ?1)";

const COLLECTIONS: &str = "
    SELECT record FROM execution_intents
    WHERE json_array_length(record, '$.collect') > 0
    ORDER BY instance <= ?1, instance
    LIMIT ?2";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intent {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    collect: Vec<AttemptId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    checkpoints: Vec<Checkpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    restore: Option<RestoreSource>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    templates: Vec<Template>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    collected: Vec<WorkerRecord>,
    instance: Instance,
    command: NonZeroU64,
    pub observation: NonZeroU64,
    ownership: Option<WorkerRecord>,
    completion: Option<Completion>,
}

pub fn read(connection: &Connection) -> Result<Option<Receipt>, StoreError> {
    if records::count(connection, PROJECTION_TABLES, [])? != 5 {
        return Err(StoreError::conflict(
            "worker execution projection is incomplete",
        ));
    }

    let (sequence, digest): (i64, Option<String>) = connection.query_row(
        "SELECT sequence, digest FROM execution_head WHERE id = 1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    match (sequence, digest) {
        (0, None) => Ok(None),
        (sequence, Some(digest)) if sequence > 0 && ContentDigest::from_hex(&digest).is_ok() => {
            Ok(Some(Receipt {
                sequence: positive(sequence)?,
                digest,
            }))
        }
        _ => Err(StoreError::conflict("worker execution history is invalid")),
    }
}

fn positive(sequence: i64) -> Result<NonZeroU64, StoreError> {
    u64::try_from(sequence)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or_else(|| StoreError::corrupt("worker execution sequence"))
}

pub fn next(sequence: NonZeroU64) -> Result<NonZeroU64, StoreError> {
    sequence
        .get()
        .checked_add(1)
        .filter(|v| *v <= i64::MAX as u64)
        .and_then(NonZeroU64::new)
        .ok_or_else(|| StoreError::conflict("worker execution sequence exhausted"))
}

fn get_intent(connection: &Connection, id: InstanceId) -> Result<Option<Intent>, StoreError> {
    records::get(
        connection,
        "SELECT record FROM execution_intents WHERE instance = ?1",
        [id],
    )
}

pub fn intent(connection: &Connection, id: InstanceId) -> Result<Intent, StoreError> {
    let value = get_intent(connection, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    if value.instance.id != id {
        return Err(StoreError::corrupt("worker intent identity"));
    }
    Ok(value)
}

fn proof(connection: &Connection, attempt: AttemptId) -> Result<Option<WorkerRecord>, StoreError> {
    records::get(
        connection,
        "SELECT record FROM attempts WHERE id = ?1",
        [attempt],
    )
}

fn owner(connection: &Connection, attempt: AttemptId) -> Result<Option<InstanceId>, StoreError> {
    Ok(connection
        .query_row(
            "SELECT instance FROM execution_attempts WHERE attempt = ?1",
            [attempt],
            |row| row.get(0),
        )
        .optional()?)
}

pub fn save(connection: &Connection, value: &Intent) -> Result<(), StoreError> {
    let id = value.instance.id;
    connection.execute(SAVE_INTENT, params![id, records::encode(value)?])?;
    let observation = Observation {
        management: super::management::worker_observations(connection, value.instance.id)?,
        checkpoints: value.checkpoints.clone(),
        collected: value.collected.clone(),
        sequence: value.observation,
        command_sequence: value.command,
        instance: value.instance.clone(),
        ownership: value.ownership.clone(),
        completion: value.completion.clone(),
    };
    connection.execute(SAVE_OUTBOX, params![id, records::encode(&observation)?])?;
    Ok(())
}

fn attempts(connection: &Connection, id: InstanceId) -> Result<Vec<Attempt>, StoreError> {
    records::list(
        connection,
        "SELECT record FROM execution_attempts WHERE instance = ?1 ORDER BY attempt",
        [id],
    )
}

impl WorkerJournal {
    pub fn get_execution_receipt(&self) -> Result<Option<Receipt>, StoreError> {
        read(&self.connection)
    }

    pub fn accept_execution(&mut self, delivery: &Delivery) -> Result<Receipt, StoreError> {
        let command = &delivery.command;
        let receipt = checked_receipt(command)?;
        let tx = self.connection.write()?;
        agent::check_session(&tx, &delivery.session)?;
        let old = read(&tx)?;
        if let Some(old) = &old {
            if old == &receipt {
                return Ok(receipt);
            }
            if receipt.sequence <= old.sequence {
                return Err(StoreError::conflict(
                    "stale or conflicting execution command",
                ));
            }
        }

        if receipt.sequence.get() != old.map_or(1, |old| old.sequence.get() + 1) {
            return Err(StoreError::conflict("execution command sequence has a gap"));
        }

        let ownership = check_command(&tx, delivery)?;
        let incoming = &command.instance;
        let previous = get_intent(&tx, incoming.id)?;
        match &previous {
            Some(old) => retire_attempts(&tx, old, incoming, &ownership.attempts)?,
            None => admit_intent(&tx, delivery)?,
        }

        super::management::accept(&tx, command)?;
        bind_attempts(&tx, delivery)?;
        save(&tx, &next_intent(delivery, previous, &ownership.granted)?)?;
        tx.execute(
            "UPDATE execution_head SET sequence = ?1, digest = ?2 WHERE id = 1",
            params![
                i64::try_from(receipt.sequence.get())
                    .map_err(|_| StoreError::corrupt("worker execution sequence"))?,
                receipt.digest
            ],
        )?;
        tx.commit()?;
        Ok(receipt)
    }

    pub fn list_execution_instances(&self) -> Result<Vec<Instance>, StoreError> {
        let intents: Vec<Intent> = records::list(
            &self.connection,
            "SELECT record FROM execution_intents ORDER BY instance",
            [],
        )?;
        Ok(intents.into_iter().map(|intent| intent.instance).collect())
    }

    pub fn find_execution_instance(&self, id: InstanceId) -> Result<Instance, StoreError> {
        Ok(intent(&self.connection, id)?.instance)
    }

    pub fn accepted_execution_command(
        &self,
        instance: &Instance,
    ) -> Result<NonZeroU64, StoreError> {
        let accepted = intent(&self.connection, instance.id)?;
        if accepted.instance.attempt != instance.attempt
            || accepted.instance.spec != instance.spec
            || accepted.instance.worker != instance.worker
            || accepted.instance.desired != DesiredState::Running
        {
            return Err(StoreError::busy(
                "secret request no longer matches accepted worker intent",
            ));
        }
        Ok(accepted.command)
    }

    pub fn list_execution_attempts(&self, id: InstanceId) -> Result<Vec<Attempt>, StoreError> {
        attempts(&self.connection, id)
    }

    pub fn list_execution_collections(
        &self,
        after: Option<InstanceId>,
    ) -> Result<Vec<Attempt>, StoreError> {
        let intents: Vec<Intent> = records::list(
            &self.connection,
            COLLECTIONS,
            params![
                after.map(|id| id.to_string()).unwrap_or_default(),
                COLLECTION_BATCH as i64
            ],
        )?;
        let mut pending = Vec::new();
        for value in intents {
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

    pub fn collected_execution(&mut self, record: &WorkerRecord) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut value = intent(&tx, record.instance)?;
        if !value.collect.contains(&record.attempt) {
            return Ok(());
        }

        if record.cleanup != CleanupState::ResourcesRemoved
            || record.attempt == value.instance.attempt
            || Some(record.attempt) == value.instance.previous_attempt
        {
            return Err(StoreError::conflict(
                "cleanup receipt targets a pinned or unremoved attempt",
            ));
        }

        let proof = proof(&tx, record.attempt)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        if proof.instance != record.instance || proof.cleanup != CleanupState::ResourcesRemoved {
            return Err(StoreError::conflict(
                "cleanup has no durable local removal proof",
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

    pub fn observe_execution(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        state: ObservedState,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut value = intent(&tx, id)?;
        if value.instance.observed == state
            || !capsid_model::accepts_observation(&value.instance, attempt, &state)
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
            "UPDATE execution_attempts SET record = ?1 WHERE attempt = ?2 AND instance = ?3",
            params![records::encode(&record)?, attempt, id],
        )?;
        Ok(tx.commit()?)
    }

    pub fn list_checkpoint_work(&self) -> Result<Vec<Checkpoint>, StoreError> {
        Ok(self
            .execution_intents()?
            .into_iter()
            .flat_map(|intent| intent.checkpoints)
            .filter(|record| matches!(record.state, State::Creating | State::Deleting))
            .collect())
    }

    pub fn observe_checkpoint_work(&mut self, record: &Checkpoint) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut value = intent(&tx, record.instance)?;
        let Some(old) = value.checkpoints.iter_mut().find(|old| old.id == record.id) else {
            return Ok(());
        };
        old.clone_from(record);
        value.observation = next(value.observation)?;
        save(&tx, &value)?;
        Ok(tx.commit()?)
    }

    // Checkpoints this worker captured whose copy the controllers asked for.
    pub fn list_checkpoint_exports(&self) -> Result<Vec<Checkpoint>, StoreError> {
        Ok(self
            .execution_intents()?
            .into_iter()
            .flat_map(|intent| intent.checkpoints)
            .filter(|record| {
                matches!(record.state, State::Ready) && record.export == Some(Export::Requested)
            })
            .collect())
    }

    // Templates the controllers asked this worker to capture.
    pub fn list_template_captures(&self) -> Result<Vec<Template>, StoreError> {
        Ok(self
            .execution_intents()?
            .into_iter()
            .flat_map(|intent| intent.templates)
            .collect())
    }

    // The checkpoint each current attempt restores from.
    pub fn list_restore_sources(&self) -> Result<Vec<(Instance, RestoreSource)>, StoreError> {
        Ok(self
            .execution_intents()?
            .into_iter()
            .filter_map(|intent| intent.restore.map(|restore| (intent.instance, restore)))
            .collect())
    }

    fn execution_intents(&self) -> Result<Vec<Intent>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM execution_intents ORDER BY instance",
            [],
        )
    }

    pub fn checkpoint_capture_pending(&self, id: InstanceId) -> Result<bool, StoreError> {
        Ok(get_intent(&self.connection, id)?.is_some_and(|value| {
            value
                .checkpoints
                .iter()
                .any(|record| matches!(record.state, State::Creating))
        }))
    }

    pub fn checkpoint_restore_source(
        &self,
        id: InstanceId,
        attempt: AttemptId,
    ) -> Result<Option<RestoreSource>, StoreError> {
        Ok(get_intent(&self.connection, id)?
            .filter(|value| value.instance.attempt == attempt)
            .and_then(|value| value.restore))
    }

    pub fn list_execution_observations(&self) -> Result<Vec<Observation>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM execution_outbox ORDER BY instance",
            [],
        )
    }

    pub fn acknowledge_execution(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        sequence: NonZeroU64,
    ) -> Result<bool, StoreError> {
        let tx = self.connection.write()?;
        let mut value = intent(&tx, id)?;
        if value.instance.attempt != attempt || value.observation != sequence {
            return Ok(false);
        }

        let changed = tx.execute("DELETE FROM execution_outbox WHERE instance = ?1", [id])?;
        if changed != 0 {
            super::management::confirmed(&tx, id)?;
        }

        if value.instance.observed == ObservedState::Removed {
            value.completion = None;
            tx.execute(
                "UPDATE execution_intents SET record = ?1 WHERE instance = ?2",
                params![records::encode(&value)?, id],
            )?;
        }

        tx.commit()?;
        Ok(changed != 0)
    }

    pub fn complete_execution(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> Result<(), StoreError> {
        application.validate()?;
        serial.validate()?;
        let tx = self.connection.write()?;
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

            if owner(&self.connection, record.attempt)? != Some(record.instance) {
                return Err(StoreError::conflict(
                    "unrecognized worker execution; restore accepted intent before starting this agent",
                ));
            }
        }
        Ok(())
    }
}

struct CommandOwnership {
    attempts: HashSet<AttemptId>,
    granted: HashSet<AttemptId>,
}

fn checked_receipt(command: &execution::Command) -> Result<Receipt, StoreError> {
    let bytes = serde_json::to_vec(command)?;
    if command.protocol != versions::CLUSTER_PROTOCOL
        || bytes.len() > execution::MAX_COMMAND_BYTES
        || command.sequence.get() > i64::MAX as u64
    {
        return Err(StoreError::invalid(
            "unsupported or oversized execution command",
        ));
    }

    Ok(Receipt {
        sequence: command.sequence,
        digest: ContentDigest::of(&bytes).hex().to_owned(),
    })
}

fn check_command(
    connection: &Connection,
    delivery: &Delivery,
) -> Result<CommandOwnership, StoreError> {
    let command = &delivery.command;
    let incoming = &command.instance;
    if incoming
        .worker
        .is_some_and(|node| node != delivery.session.node)
    {
        return Err(StoreError::conflict(
            "execution command targets another worker",
        ));
    }

    incoming.spec.validate()?;
    super::volumes::check_worker_mounts(connection, incoming, delivery.session.node)?;
    if incoming.spec.argv.first().is_none_or(|v| v.is_empty()) {
        return Err(StoreError::invalid("invalid worker executable"));
    }

    let attempts: HashSet<_> = command.attempts.iter().map(|a| a.id).collect();
    if command.attempts.len() > HISTORY_CAPACITY + 1
        || attempts.len() != command.attempts.len()
        || !attempts.contains(&incoming.attempt)
        || command.attempts.iter().any(|a| a.instance != incoming.id)
    {
        return Err(StoreError::conflict(
            "execution command attempt ownership is incomplete or inconsistent",
        ));
    }

    let granted: HashSet<_> = command.collect.iter().copied().collect();
    if granted.len() != command.collect.len()
        || granted.len() > COLLECTION_BATCH
        || granted.iter().any(|id| {
            !attempts.contains(id)
                || *id == incoming.attempt
                || Some(*id) == incoming.previous_attempt
        })
    {
        return Err(StoreError::conflict(
            "collection grant includes a pinned or unknown attempt",
        ));
    }
    Ok(CommandOwnership { attempts, granted })
}

// A restored volume replaces the volume a stopped instance mounts; the spec
// changes only in the volume IDs it names. The controller restores a volume
// only once the instance stopped, so the old intent already asked for that.
fn remapped(old: &Instance, incoming: &Instance) -> bool {
    if old.desired == DesiredState::Running || old.spec.mounts.len() != incoming.spec.mounts.len() {
        return false;
    }

    let mut spec = old.spec.clone();
    for (mount, next) in spec.mounts.iter_mut().zip(&incoming.spec.mounts) {
        mount.volume = next.volume;
    }
    spec == incoming.spec
}

fn retire_attempts(
    connection: &Connection,
    old: &Intent,
    incoming: &Instance,
    commanded: &HashSet<AttemptId>,
) -> Result<(), StoreError> {
    if old.instance.project != incoming.project
        || old.instance.worker != incoming.worker
        || old.instance.job_group != incoming.job_group
        || old.instance.spec != incoming.spec && !remapped(&old.instance, incoming)
        || old.instance.publisher != incoming.publisher
        || old.instance.creation_input != incoming.creation_input
        || (old.instance.attempt == incoming.attempt
            && old.instance.startup_workspaces != incoming.startup_workspaces)
        || matches!(old.instance.observed, ObservedState::Removed)
            && (incoming.attempt != old.instance.attempt
                || incoming.desired != DesiredState::Absent)
    {
        return Err(StoreError::conflict(
            "execution command changes immutable instance ownership",
        ));
    }

    let retained = attempts(connection, incoming.id)?;
    if old.instance.attempt != incoming.attempt {
        let proof = proof(connection, old.instance.attempt)?;
        // An unknown outcome is fine once termination is confirmed:
        // the controller retries one only under `unless_stopped`.
        if retained.iter().any(|a| a.id == incoming.attempt)
            || incoming.previous_attempt != Some(old.instance.attempt)
            || !matches!(
                old.instance.observed,
                ObservedState::Stopped { .. }
                    | ObservedState::Failed { .. }
                    | ObservedState::Unknown { .. }
            )
            || proof.is_none_or(|p| p.instance != incoming.id || p.cleanup == CleanupState::Pending)
        {
            return Err(StoreError::conflict(
                "new execution attempt lacks prior termination proof",
            ));
        }
    } else if incoming.previous_attempt != old.instance.previous_attempt {
        return Err(StoreError::conflict(
            "execution command changed the current attempt's disk predecessor",
        ));
    }

    for attempt in retained {
        if commanded.contains(&attempt.id) {
            continue;
        }

        if proof(connection, attempt.id)?.is_none_or(|p| {
            p.instance != incoming.id || p.cleanup != CleanupState::ResourcesRemoved
        }) {
            return Err(StoreError::conflict(
                "command drops an attempt before resource removal",
            ));
        }

        connection.execute(
            "DELETE FROM execution_attempts WHERE attempt = ?1",
            [attempt.id],
        )?;
        connection.execute(
            "INSERT OR IGNORE INTO execution_retired_attempts VALUES (?1, ?2)",
            params![attempt.id, incoming.id],
        )?;
        connection.execute(FORGET_REMOVED, [attempt.id])?;
    }
    Ok(())
}

fn admit_intent(connection: &Connection, delivery: &Delivery) -> Result<(), StoreError> {
    let command = &delivery.command;
    records::ensure_capacity(
        connection,
        ACTIVE_INTENTS,
        [],
        execution::ACTIVE_CAPACITY as u64,
        StoreError::busy("worker accepted instance capacity reached"),
    )?;
    if command.instance.previous_attempt.is_some() || command.attempts.len() != 1 {
        return Err(StoreError::conflict(
            "new worker intent cannot adopt an unknown disk or attempt history",
        ));
    }
    Ok(())
}

fn bind_attempts(connection: &Connection, delivery: &Delivery) -> Result<(), StoreError> {
    let incoming = &delivery.command.instance;
    for attempt in &delivery.command.attempts {
        let owner = owner(connection, attempt.id)?;
        if owner.is_some_and(|id| id != incoming.id) {
            return Err(StoreError::conflict(
                "attempt already belongs to another instance",
            ));
        }

        if owner.is_none() && records::exists(connection, PRIOR_OWNERSHIP, [attempt.id])? {
            return Err(StoreError::conflict(
                "execution attempt already has prior worker ownership",
            ));
        }

        connection.execute(
            "INSERT OR IGNORE INTO execution_attempts VALUES (?1, ?2, ?3)",
            params![attempt.id, incoming.id, records::encode(attempt)?],
        )?;
    }
    Ok(())
}

fn next_intent(
    delivery: &Delivery,
    previous: Option<Intent>,
    granted: &HashSet<AttemptId>,
) -> Result<Intent, StoreError> {
    let command = &delivery.command;
    let mut instance = command.instance.clone();
    let same_attempt = previous
        .as_ref()
        .is_some_and(|p| p.instance.attempt == instance.attempt);
    let observation = previous
        .as_ref()
        .map(|p| next(p.observation))
        .transpose()?
        .unwrap_or(NonZeroU64::MIN);
    // The worker's copy of a checkpoint carries its progress on the work the
    // controller sends; a record the controller no longer sends is finished.
    // A copy from earlier work, such as a capture the controller has since
    // accepted, gives way to the record that asks for the next step.
    let checkpoints = command
        .checkpoints
        .iter()
        .map(|incoming| {
            previous
                .as_ref()
                .and_then(|p| p.checkpoints.iter().find(|old| old.id == incoming.id))
                .filter(|old| continues(incoming, old))
                .unwrap_or(incoming)
                .clone()
        })
        .collect();
    let Some(previous) = previous else {
        return Ok(Intent {
            collect: command.collect.clone(),
            checkpoints,
            restore: command.restore.clone(),
            templates: command.templates.clone(),
            collected: Vec::new(),
            instance,
            command: command.sequence,
            observation,
            ownership: None,
            completion: None,
        });
    };

    if same_attempt {
        instance.observed = previous.instance.observed.clone();
    }
    Ok(Intent {
        collect: command.collect.clone(),
        checkpoints,
        restore: command.restore.clone(),
        templates: command.templates.clone(),
        collected: previous
            .collected
            .into_iter()
            .filter(|r| granted.contains(&r.attempt))
            .collect(),
        instance,
        command: command.sequence,
        observation,
        ownership: if same_attempt {
            previous.ownership
        } else {
            None
        },
        completion: if same_attempt {
            previous.completion
        } else {
            None
        },
    })
}

fn continues(incoming: &Checkpoint, old: &Checkpoint) -> bool {
    match incoming.state {
        State::Creating => true,
        State::Deleting => matches!(old.state, State::Deleting | State::Deleted),
        _ => false,
    }
}

pub fn ownership_changed(connection: &Connection, record: &WorkerRecord) -> Result<(), StoreError> {
    let Some(mut value) = get_intent(connection, record.instance)? else {
        return Ok(());
    };
    if value.instance.attempt == record.attempt && value.ownership.as_ref() != Some(record) {
        value.ownership = Some(record.clone());
        value.observation = next(value.observation)?;
        save(connection, &value)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
