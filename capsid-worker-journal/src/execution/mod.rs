mod lease;

use std::{
    collections::{BTreeSet, HashSet},
    num::NonZeroU64,
};

use capsid_core::len_u64;
use capsid_database::{Resource, Result, StoreError, records, sql::Transactions};
use capsid_host::BootTime;
use capsid_model::{
    Attempt, AttemptId, DesiredState, Instance, InstanceId, ObservedState, Validate,
    checkpoint::{Checkpoint, Export, Purpose, RestoreSource, State},
    execution::{
        self, COLLECTION_BATCH, Completion, Delivery, HISTORY_CAPACITY, Held, Inventory,
        Observation, Receipt,
    },
    logs::RetainedLog,
    time::UnixMillis,
    versions,
    worker::{CleanupState, WorkerRecord},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use self::lease::HeldLease;
use crate::{
    WorkerJournal, agent, forget_removed, get_attempt, held, management, next, retire_attempt,
    volumes,
};

const COUNT_PROJECTION_TABLES: &str = "
    SELECT COUNT(*) FROM sqlite_schema
    WHERE type = 'table' AND name IN (
        'execution_head',
        'execution_intents',
        'execution_attempts',
        'execution_outbox',
        'execution_retired_attempts'
    )";

const PUT_INTENT: &str = "
    INSERT INTO execution_intents (instance, record) VALUES (?1, ?2)
    ON CONFLICT(instance) DO UPDATE SET record = excluded.record";

const PUT_OUTBOX: &str = "
    INSERT INTO execution_outbox (instance, position, record)
    VALUES (?1, (SELECT COALESCE(MAX(position), 0) + 1 FROM execution_outbox), ?2)
    ON CONFLICT(instance) DO UPDATE SET record = excluded.record";

const EXECUTION_HEAD: &str = "SELECT sequence, digest FROM execution_head WHERE id = 1";

const SET_EXECUTION_HEAD: &str =
    "UPDATE execution_head SET sequence = ?1, digest = ?2 WHERE id = 1";

const INTENT_BY_INSTANCE: &str = "SELECT record FROM execution_intents WHERE instance = ?1";

const LIST_INTENTS: &str = "SELECT record FROM execution_intents ORDER BY instance";

const UPDATE_INTENT: &str = "UPDATE execution_intents SET record = ?2 WHERE instance = ?1";

const ATTEMPT_OWNER: &str = "SELECT instance FROM execution_attempts WHERE attempt = ?1";

const LIST_ATTEMPTS_BY_INSTANCE: &str =
    "SELECT record FROM execution_attempts WHERE instance = ?1 ORDER BY attempt";

const INSERT_ATTEMPT: &str = "
    INSERT OR IGNORE INTO execution_attempts (attempt, instance, record) VALUES (?1, ?2, ?3)";

const UPDATE_ATTEMPT: &str =
    "UPDATE execution_attempts SET record = ?3 WHERE attempt = ?1 AND instance = ?2";

const DELETE_ATTEMPT: &str = "DELETE FROM execution_attempts WHERE attempt = ?1";

const LIST_OUTBOX: &str = "SELECT record FROM execution_outbox ORDER BY position";

const DEFER_OUTBOX: &str = "
    UPDATE execution_outbox
    SET position = (SELECT MAX(position) + 1 FROM execution_outbox)
    WHERE instance = ?1";

const DELETE_OUTBOX: &str = "DELETE FROM execution_outbox WHERE instance = ?1";

const OBSERVATION: &str = "worker observation sequence";

const COUNT_KEPT_INTENTS: &str = "
    SELECT COUNT(*) FROM execution_intents
    WHERE json_extract(record, '$.instance.observed.kind') <> 'removed'";

const HAS_PRIOR_OWNER: &str = "
    SELECT EXISTS(SELECT 1 FROM attempts WHERE id = ?1)
    OR EXISTS(SELECT 1 FROM execution_retired_attempts WHERE attempt = ?1)
    OR EXISTS(SELECT 1 FROM execution_management WHERE id = ?1)";

const LIST_COLLECTIONS: &str = "
    SELECT record FROM execution_intents
    WHERE json_array_length(record, '$.collect') > 0
    ORDER BY instance <= ?1, instance
    LIMIT ?2";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Intent {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    collect: Vec<AttemptId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    checkpoints: Vec<Checkpoint>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    restore: Option<RestoreSource>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    lease: Option<HeldLease>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    collected: Vec<WorkerRecord>,

    instance: Instance,

    command: NonZeroU64,

    observation: NonZeroU64,

    ownership: Option<WorkerRecord>,

    completion: Option<Completion>,
}

pub(crate) fn get_receipt(connection: &Connection) -> Result<Option<Receipt>> {
    if records::count(connection, COUNT_PROJECTION_TABLES, [])? != 5 {
        return Err(StoreError::corrupt(
            "worker execution projection is incomplete",
        ));
    }

    let (sequence, digest): (u64, Option<ContentDigest>) =
        records::one_row(connection, EXECUTION_HEAD, [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    match (NonZeroU64::new(sequence), digest) {
        (None, None) => Ok(None),
        (Some(sequence), Some(digest)) => Ok(Some(Receipt { sequence, digest })),
        _ => Err(StoreError::corrupt("worker execution history is invalid")),
    }
}

fn get_intent(connection: &Connection, id: InstanceId) -> Result<Option<Intent>> {
    records::get(connection, INTENT_BY_INSTANCE, [id])
}

pub(crate) fn get_instance(connection: &Connection, id: InstanceId) -> Result<Option<Instance>> {
    Ok(get_intent(connection, id)?.map(|intent| intent.instance))
}

pub(crate) fn find_intent(connection: &Connection, id: InstanceId) -> Result<Intent> {
    let value = get_intent(connection, id)?
        .ok_or_else(|| StoreError::missing(Resource::Instance, id.to_string()))?;
    if value.instance.id != id {
        return Err(StoreError::corrupt(
            "stored worker intent identity is corrupt",
        ));
    }
    Ok(value)
}

fn get_owner(connection: &Connection, attempt: AttemptId) -> Result<Option<InstanceId>> {
    records::value(connection, ATTEMPT_OWNER, [attempt])
}

fn save(connection: &Connection, value: &Intent) -> Result<()> {
    let id = value.instance.id;
    records::execute(connection, PUT_INTENT, params![id, records::encode(value)?])?;
    let observation = Observation {
        management: management::list_observations(connection, value.instance.id)?,
        checkpoints: value.checkpoints.clone(),
        lease: value.lease.as_ref().map(HeldLease::report),
        collected: value.collected.clone(),
        sequence: value.observation,
        command_sequence: value.command,
        instance: value.instance.clone(),
        ownership: value.ownership.clone(),
        held: held::span(connection, value.instance.attempt)?,
        completion: value.completion.clone(),
    };
    records::execute(
        connection,
        PUT_OUTBOX,
        params![id, records::encode(&observation)?],
    )?;
    Ok(())
}

// Saves a changed intent as a new observation for the controllers.
pub(crate) fn save_changed(connection: &Connection, value: &mut Intent) -> Result<()> {
    value.observation = next(value.observation.get(), OBSERVATION)?;
    save(connection, value)
}

fn list_attempts(connection: &Connection, id: InstanceId) -> Result<Vec<Attempt>> {
    records::list(connection, LIST_ATTEMPTS_BY_INSTANCE, [id])
}

impl WorkerJournal {
    // Stops an instance the controller does not know, as after a restore
    // from a snapshot older than the instance; its record stays here.
    pub fn stop_unknown_execution(&mut self, id: InstanceId) -> Result<()> {
        let tx = self.connection.write()?;
        let Some(mut intent) = get_intent(&tx, id)? else {
            return Ok(());
        };
        let observed = &intent.instance.observed;
        let over = observed.ended() || *observed == ObservedState::Removed;
        if intent.instance.desired != DesiredState::Running && !over {
            return Ok(());
        }

        // The controller names it until it hears that it ended.
        intent.instance.desired = DesiredState::Stopped;
        save(&tx, &intent)?;
        Ok(tx.commit()?)
    }

    // What this worker has, with those of `created` that it removed.
    pub fn inventory(&self, created: &[InstanceId]) -> Result<Inventory> {
        let _snapshot = self.connection.snapshot()?;
        let mut inventory = Inventory {
            volumes: volumes::list_held(&self.connection)?,
            ..Inventory::default()
        };
        for intent in self.list_intents()? {
            let instance = intent.instance;
            if instance.observed == ObservedState::Removed {
                if created.contains(&instance.id) {
                    inventory.removed.push(instance.id);
                }

                continue;
            }

            inventory.instances.push(Held {
                instance: instance.id,
                attempt: instance.attempt,
                previous_attempt: instance.previous_attempt,
                desired: instance.desired,
                startup_workspaces: instance.startup_workspaces,
                mounts: instance
                    .spec
                    .mounts
                    .iter()
                    .map(|mount| mount.volume)
                    .collect(),
                attempts: list_attempts(&self.connection, instance.id)?
                    .into_iter()
                    .map(|attempt| attempt.id)
                    .collect::<BTreeSet<_>>(),
            });
        }
        Ok(inventory)
    }

    pub fn get_execution_receipt(&self) -> Result<Option<Receipt>> {
        get_receipt(&self.connection)
    }

    pub fn accept_execution(
        &mut self,
        delivery: &Delivery,
        uptime: &BootTime,
        now: UnixMillis,
    ) -> Result<Receipt> {
        let command = &delivery.command;
        let receipt = checked_receipt(command)?;
        let tx = self.connection.write()?;
        agent::check_session(&tx, &delivery.session)?;
        let old = get_receipt(&tx)?;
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

        let ownership = check_command(delivery)?;
        let incoming = &command.instance;
        let previous = get_intent(&tx, incoming.id)?;
        // An attempt that this worker took had its volumes then. They leave
        // with an instance that another worker takes over, and orders from
        // before it has landed there must not hold up the ones after them.
        let taken = previous
            .as_ref()
            .is_some_and(|old| old.instance.attempt == incoming.attempt);
        if !taken {
            volumes::check_worker_mounts(&tx, incoming, delivery.session.node)?;
        }

        match &previous {
            Some(old) if returned(old, incoming) => {
                admit_intent(&tx, delivery)?;
                drop_attempts(&tx, incoming.id, &ownership.attempts)?;
            }
            Some(old) => retire_attempts(&tx, old, incoming, &ownership.attempts)?,
            None => admit_intent(&tx, delivery)?,
        }

        management::accept(&tx, command)?;
        bind_attempts(&tx, delivery)?;
        save(
            &tx,
            &next_intent(delivery, previous, &ownership.granted, uptime, now)?,
        )?;
        records::execute(
            &tx,
            SET_EXECUTION_HEAD,
            params![receipt.sequence, receipt.digest],
        )?;
        tx.commit()?;
        Ok(receipt)
    }

    pub fn list_execution_instances(&self) -> Result<Vec<Instance>> {
        Ok(self
            .list_intents()?
            .into_iter()
            .map(|intent| intent.instance)
            .collect())
    }

    pub fn find_execution_instance(&self, id: InstanceId) -> Result<Instance> {
        Ok(find_intent(&self.connection, id)?.instance)
    }

    pub fn accepted_execution_command(&self, instance: &Instance) -> Result<NonZeroU64> {
        let accepted = find_intent(&self.connection, instance.id)?;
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

    pub fn list_execution_attempts(&self, id: InstanceId) -> Result<Vec<Attempt>> {
        list_attempts(&self.connection, id)
    }

    pub fn list_execution_collections(&self, after: Option<InstanceId>) -> Result<Vec<Attempt>> {
        let _snapshot = self.connection.snapshot()?;
        let intents: Vec<Intent> = records::list(
            &self.connection,
            LIST_COLLECTIONS,
            params![after.map_or_default(|id| id.to_string()), COLLECTION_BATCH],
        )?;
        let mut pending = Vec::new();
        for value in intents {
            for attempt in list_attempts(&self.connection, value.instance.id)? {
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

    pub fn collected_execution(&mut self, record: &WorkerRecord) -> Result<()> {
        let tx = self.connection.write()?;
        let mut value = find_intent(&tx, record.instance)?;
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

        let proof = get_attempt(&tx, record.attempt)?
            .ok_or_else(|| StoreError::missing(Resource::Attempt, record.attempt.to_string()))?;
        if proof.instance != record.instance || proof.cleanup != CleanupState::ResourcesRemoved {
            return Err(StoreError::conflict(
                "cleanup has no durable local removal proof",
            ));
        }

        if value.collected.iter().any(|r| r.attempt == record.attempt) {
            return Ok(());
        }

        value.collected.push(proof);
        save_changed(&tx, &mut value)?;
        Ok(tx.commit()?)
    }

    pub fn observe_execution(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        state: ObservedState,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut value = find_intent(&tx, id)?;
        if value.instance.observed == state || !value.instance.accepts_observation(attempt, &state)
        {
            return Ok(());
        }

        value.instance.observed = state.clone();
        save_changed(&tx, &mut value)?;
        let record = Attempt {
            id: attempt,
            instance: id,
            observed: state,
        };
        records::update(
            &tx,
            UPDATE_ATTEMPT,
            params![attempt, id, records::encode(&record)?],
            Resource::Attempt,
            attempt,
        )?;
        Ok(tx.commit()?)
    }

    pub fn list_checkpoint_work(&self) -> Result<Vec<Checkpoint>> {
        Ok(self
            .list_intents()?
            .into_iter()
            .flat_map(|intent| intent.checkpoints)
            .filter(|record| matches!(record.state, State::Creating | State::Deleting))
            .collect())
    }

    pub fn observe_checkpoint_work(&mut self, record: &Checkpoint) -> Result<()> {
        let tx = self.connection.write()?;
        let mut value = find_intent(&tx, record.instance)?;
        let Some(old) = value.checkpoints.iter_mut().find(|old| old.id == record.id) else {
            return Ok(());
        };
        old.clone_from(record);
        save_changed(&tx, &mut value)?;
        Ok(tx.commit()?)
    }

    // Checkpoints this worker captured whose copy the controllers asked for.
    pub fn list_checkpoint_exports(&self) -> Result<Vec<Checkpoint>> {
        Ok(self
            .list_intents()?
            .into_iter()
            .flat_map(|intent| intent.checkpoints)
            .filter(|record| {
                matches!(record.state, State::Ready | State::Restoring { .. })
                    && record.export == Some(Export::Requested)
            })
            .collect())
    }

    // The checkpoint each current attempt restores from.
    pub fn list_restore_sources(&self) -> Result<Vec<(Instance, RestoreSource)>> {
        Ok(self
            .list_intents()?
            .into_iter()
            .filter_map(|intent| intent.restore.map(|restore| (intent.instance, restore)))
            .collect())
    }

    fn list_intents(&self) -> Result<Vec<Intent>> {
        records::list(&self.connection, LIST_INTENTS, [])
    }

    // The controller stops an instance for a capture in the command that asks
    // for it. A capture that failed and left the source running takes that stop
    // back, which the worker learns from the next command.
    pub fn checkpoint_capture_pending(&self, id: InstanceId) -> Result<bool> {
        Ok(get_intent(&self.connection, id)?
            .is_some_and(|value| value.checkpoints.iter().any(holds_source)))
    }

    pub fn checkpoint_restore_source(
        &self,
        id: InstanceId,
        attempt: AttemptId,
    ) -> Result<Option<RestoreSource>> {
        Ok(get_intent(&self.connection, id)?
            .filter(|value| value.instance.attempt == attempt)
            .and_then(|value| value.restore))
    }

    // What the controllers haven't acknowledged yet, the oldest first.
    pub fn list_execution_observations(&self) -> Result<Vec<Observation>> {
        records::list(&self.connection, LIST_OUTBOX, [])
    }

    // Lets the other observations go before one that the controller refused.
    pub fn defer_observation(&mut self, id: InstanceId) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(&tx, DEFER_OUTBOX, [id])?;
        Ok(tx.commit()?)
    }

    // Differs from its last value when the journal changed, here or through
    // another connection.
    pub fn version(&self) -> Result<(i64, u64)> {
        let others = records::one(&self.connection, "PRAGMA data_version", [])?;
        Ok((others, self.connection.total_changes()))
    }

    pub fn acknowledge_execution(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        sequence: NonZeroU64,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut value = find_intent(&tx, id)?;
        if value.instance.attempt != attempt || value.observation != sequence {
            return Ok(false);
        }

        let changed = records::execute(&tx, DELETE_OUTBOX, [id])?;
        if changed != 0 {
            management::confirm(&tx, id)?;
        }

        if value.instance.observed == ObservedState::Removed {
            value.completion = None;
            records::update(
                &tx,
                UPDATE_INTENT,
                params![id, records::encode(&value)?],
                Resource::Instance,
                id,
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
    ) -> Result<()> {
        application.validate()?;
        serial.validate()?;
        let tx = self.connection.write()?;
        let mut value = find_intent(&tx, id)?;
        if value.instance.attempt != attempt || !value.instance.observed.ended() {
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
        save_changed(&tx, &mut value)?;
        Ok(tx.commit()?)
    }

    pub fn check_execution_history(&self) -> Result<()> {
        for record in self.list_attempts()? {
            if record.cleanup == CleanupState::ResourcesRemoved {
                continue;
            }

            if get_owner(&self.connection, record.attempt)? != Some(record.instance) {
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

fn checked_receipt(command: &execution::Command) -> Result<Receipt> {
    let bytes = serde_json::to_vec(command)?;
    if command.protocol != versions::CLUSTER_PROTOCOL || bytes.len() > execution::MAX_COMMAND_BYTES
    {
        return Err(StoreError::invalid(
            "unsupported or oversized execution command",
        ));
    }

    Ok(Receipt {
        sequence: command.sequence,
        digest: ContentDigest::of(&bytes),
    })
}

fn check_command(delivery: &Delivery) -> Result<CommandOwnership> {
    let command = &delivery.command;
    let incoming = &command.instance;
    if incoming.worker != delivery.session.node {
        return Err(StoreError::conflict(
            "execution command targets another worker",
        ));
    }

    incoming.spec.validate()?;
    if incoming.spec.argv.first().is_none_or(String::is_empty) {
        return Err(StoreError::invalid("invalid worker executable"));
    }

    let attempts: HashSet<_> = command.attempts.iter().map(|a| a.id).collect();
    if len_u64(command.attempts.len()) > HISTORY_CAPACITY + 1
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
// only once the instance stopped, so the old intent already asked for that,
// unless a restored controller knows only the volume from before and stops it.
pub(crate) fn remapped(old: &Instance, incoming: &Instance) -> bool {
    if old.desired == DesiredState::Running && incoming.desired == DesiredState::Running
        || old.spec.mounts.len() != incoming.spec.mounts.len()
    {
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
) -> Result<()> {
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

    if old.instance.attempt != incoming.attempt {
        let proof = get_attempt(connection, old.instance.attempt)?;
        // An unknown outcome is fine once termination is confirmed:
        // the controller retries one only under `unless_stopped`.
        if list_attempts(connection, incoming.id)?
            .iter()
            .any(|a| a.id == incoming.attempt)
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
    } else if incoming.previous_attempt != old.instance.previous_attempt
        && old.instance.observed != ObservedState::Removed
    {
        return Err(StoreError::conflict(
            "execution command changed the current attempt's disk predecessor",
        ));
    }

    drop_attempts(connection, incoming.id, commanded)
}

// Whether an instance that this worker removed what it had of comes back, from
// another worker or as a restored controller knows it.
fn returned(old: &Intent, incoming: &Instance) -> bool {
    matches!(old.instance.observed, ObservedState::Removed)
        && old.instance.project == incoming.project
        && old.instance.attempt != incoming.attempt
}

// Forgets the attempts that the controller no longer names, whose resources
// must be gone.
fn drop_attempts(
    connection: &Connection,
    instance: InstanceId,
    commanded: &HashSet<AttemptId>,
) -> Result<()> {
    for attempt in list_attempts(connection, instance)? {
        if commanded.contains(&attempt.id) {
            continue;
        }

        if get_attempt(connection, attempt.id)?
            .is_none_or(|p| p.instance != instance || p.cleanup != CleanupState::ResourcesRemoved)
        {
            return Err(StoreError::conflict(
                "command drops an attempt before resource removal",
            ));
        }

        records::execute(connection, DELETE_ATTEMPT, [attempt.id])?;
        retire_attempt(connection, attempt.id, instance)?;
        forget_removed(connection, attempt.id)?;
    }
    Ok(())
}

fn admit_intent(connection: &Connection, delivery: &Delivery) -> Result<()> {
    let command = &delivery.command;
    records::ensure_capacity(
        connection,
        COUNT_KEPT_INTENTS,
        [],
        execution::KEPT_CAPACITY,
        || StoreError::quota_exceeded("worker keeps as many instances as it can"),
    )?;
    if command.instance.previous_attempt.is_some() || command.attempts.len() != 1 {
        return Err(StoreError::conflict(
            "new worker intent cannot adopt an unknown disk or attempt history",
        ));
    }
    Ok(())
}

fn bind_attempts(connection: &Connection, delivery: &Delivery) -> Result<()> {
    let incoming = &delivery.command.instance;
    for attempt in &delivery.command.attempts {
        let owner = get_owner(connection, attempt.id)?;
        if owner.is_some_and(|id| id != incoming.id) {
            return Err(StoreError::conflict(
                "attempt already belongs to another instance",
            ));
        }

        if owner.is_none() && records::exists(connection, HAS_PRIOR_OWNER, [attempt.id])? {
            return Err(StoreError::conflict(
                "execution attempt already has prior worker ownership",
            ));
        }

        records::execute(
            connection,
            INSERT_ATTEMPT,
            params![attempt.id, incoming.id, records::encode(attempt)?],
        )?;
    }
    Ok(())
}

fn next_intent(
    delivery: &Delivery,
    previous: Option<Intent>,
    granted: &HashSet<AttemptId>,
    uptime: &BootTime,
    now: UnixMillis,
) -> Result<Intent> {
    let command = &delivery.command;
    let mut instance = command.instance.clone();
    let observation = previous
        .as_ref()
        .map(|p| next(p.observation.get(), OBSERVATION))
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
    let mut collected = Vec::new();
    let mut ownership = None;
    let mut completion = None;
    let mut lease = None;
    if let Some(previous) = previous {
        collected = previous
            .collected
            .into_iter()
            .filter(|r| granted.contains(&r.attempt))
            .collect();
        if previous.instance.attempt == instance.attempt {
            instance.observed = previous.instance.observed;
            ownership = previous.ownership;
            completion = previous.completion;
            lease = previous.lease;
        }
    }

    let lease = lease::arm(lease, command.arm.as_ref(), &instance, uptime, now);
    // No later command brings back a member whose lease ended here.
    if instance.desired == DesiredState::Running && lease.as_ref().is_some_and(HeldLease::expired) {
        instance.desired = DesiredState::Stopped;
    }
    Ok(Intent {
        collect: command.collect.clone(),
        checkpoints,
        restore: command.restore.clone(),
        lease,
        collected,
        instance,
        command: command.sequence,
        observation,
        ownership,
        completion,
    })
}

// A save gives way to whatever comes for its sandbox.
fn holds_source(checkpoint: &Checkpoint) -> bool {
    checkpoint.purpose != Purpose::Save
        && matches!(
            checkpoint.state,
            State::Creating
                | State::Failed {
                    source_running: true,
                    ..
                }
        )
}

fn continues(incoming: &Checkpoint, old: &Checkpoint) -> bool {
    match incoming.state {
        State::Creating => true,
        State::Deleting => matches!(old.state, State::Deleting | State::Deleted),
        _ => false,
    }
}

pub(crate) fn ownership_changed(connection: &Connection, record: &WorkerRecord) -> Result<()> {
    let Some(mut value) = get_intent(connection, record.instance)? else {
        return Ok(());
    };
    if value.instance.attempt == record.attempt && value.ownership.as_ref() != Some(record) {
        value.ownership = Some(record.clone());
        save_changed(connection, &mut value)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
