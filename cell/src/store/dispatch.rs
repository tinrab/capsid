//! Controller-owned per-node delivery order and remote observation receipts.

use crate::{
    domain::{
        Attempt, AttemptId, CleanupState, DesiredState, Instance, InstanceId, NodeId,
        ObservedState, WorkerRecord,
    },
    execution::{Command, MAX_COMMAND_BYTES, Observation, Receipt, command_receipt},
    image::valid_content_id,
    remote_management::Intent,
    retention::COLLECTION_BATCH,
    versions,
};
use std::{
    collections::{BTreeSet, HashSet},
    io,
    num::NonZeroU64,
};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use super::{ControllerStore, StoreError};

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Channel {
    accepted: Option<Receipt>,
    pending: Option<Command>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Assignment {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    collection: Option<Collection>,
    command: NonZeroU64,
    fingerprint: String,
    observation: Option<(NonZeroU64, String, Observation)>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Collection {
    command: NonZeroU64,
    attempts: Vec<AttemptId>,
}

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS execution_channels(node TEXT PRIMARY KEY,record TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS execution_assignments(instance TEXT PRIMARY KEY,record TEXT NOT NULL);
         CREATE INDEX IF NOT EXISTS instances_worker ON instances(json_extract(record,'$.worker'));"
    )?;
    Ok(())
}

fn fingerprint(
    instance: &Instance,
    attempts: &[Attempt],
    collect: &[AttemptId],
    management: &[Intent],
) -> io::Result<String> {
    let mut ids = attempts.iter().map(|a| a.id).collect::<Vec<_>>();
    ids.sort_unstable();
    let base = crate::image::content_id(&serde_json::to_vec(&(
        instance.id,
        instance.attempt,
        instance.previous_attempt,
        &instance.startup_workspaces,
        &instance.spec,
        instance.desired,
        instance.operation,
        instance.publisher,
        ids,
        collect,
    ))?);
    if management.is_empty() {
        Ok(base)
    } else {
        Ok(crate::image::content_id(&serde_json::to_vec(&(
            base, management,
        ))?))
    }
}

fn assignment(connection: &Connection, id: InstanceId) -> Result<Option<Assignment>, StoreError> {
    let row: Option<String> = connection
        .query_row(
            "SELECT record FROM execution_assignments WHERE instance=?1",
            [id.to_string()],
            |r| r.get(0),
        )
        .optional()?;
    row.map(|r| serde_json::from_str(&r).map_err(StoreError::from))
        .transpose()
}

/// Prepared images that controller intent references: those of current
/// instances, of ready workload sources, which rollback reuses, and of
/// unreleased management runtimes.
pub(crate) fn referenced_images(connection: &Connection) -> Result<BTreeSet<String>, StoreError> {
    let mut statement = connection.prepare(
        "SELECT json_extract(record,'$.spec.image') FROM instances
         UNION SELECT json_extract(record,'$.state.resolved.image') FROM workload_sources
         WHERE json_extract(record,'$.state.kind')='ready'
         UNION SELECT json_extract(record,'$.intent.runtime_image') FROM remote_management
         WHERE json_extract(record,'$.state.kind')<>'released'",
    )?;
    let images = statement
        .query_map([], |row| row.get::<_, Option<String>>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(images
        .into_iter()
        .flatten()
        .filter(|image| valid_content_id(image))
        .collect())
}

/// Current accepted resource proof and outstanding historical collection grants.
pub(crate) fn recovery_ownership(
    connection: &Connection,
    instance: &Instance,
) -> Result<(Option<WorkerRecord>, Vec<AttemptId>), StoreError> {
    let Some(assignment) = assignment(connection, instance.id)? else {
        return Ok((None, Vec::new()));
    };
    let ownership = assignment.observation.and_then(|(_, _, observation)| {
        if observation.instance.id != instance.id
            || observation.instance.attempt != instance.attempt
            || observation.instance.worker != instance.worker
        {
            return None;
        }
        observation.ownership.filter(|ownership| {
            ownership.instance == instance.id && ownership.attempt == instance.attempt
        })
    });
    Ok((
        ownership,
        assignment
            .collection
            .map_or_else(Vec::new, |collection| collection.attempts),
    ))
}

impl ControllerStore {
    pub(crate) fn secret_execution_instance(
        &self,
        node: NodeId,
        id: InstanceId,
        attempt: AttemptId,
        command: NonZeroU64,
    ) -> Result<Instance, StoreError> {
        let instance = self.accepted_execution_instance(node, id, attempt, command)?;
        if instance.spec.secret_environment.is_empty() {
            return Err(StoreError::Conflict(
                "execution has no managed secret environment".into(),
            ));
        }
        Ok(instance)
    }

    pub(crate) fn accepted_execution_instance(
        &self,
        node: NodeId,
        id: InstanceId,
        attempt: AttemptId,
        command: NonZeroU64,
    ) -> Result<Instance, StoreError> {
        let instance = self.get(&id.to_string())?;
        if instance.worker != Some(node)
            || instance.attempt != attempt
            || instance.desired != DesiredState::Running
        {
            return Err(StoreError::Conflict(
                "delivery does not belong to the current running worker attempt".into(),
            ));
        }
        let assignment = assignment(&self.connection, id)?
            .ok_or_else(|| StoreError::Conflict("secret delivery has no assignment".into()))?;
        let row: Option<String> = self
            .connection
            .query_row(
                "SELECT record FROM execution_channels WHERE node=?1",
                [node.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        let channel: Channel = row
            .map(|row| serde_json::from_str(&row))
            .transpose()?
            .unwrap_or_default();
        if assignment.command != command
            || channel
                .accepted
                .as_ref()
                .is_none_or(|accepted| accepted.sequence < command)
        {
            return Err(StoreError::Busy(
                "secret delivery is waiting for the current command acknowledgement",
            ));
        }
        Ok(instance)
    }

    /// Reconcile a worker's durable receipt before publishing one next command.
    pub(crate) fn worker_command(
        &mut self,
        node: NodeId,
        received: Option<&Receipt>,
    ) -> Result<Option<Command>, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row: Option<String> = tx
            .query_row(
                "SELECT record FROM execution_channels WHERE node=?1",
                [node.to_string()],
                |r| r.get(0),
            )
            .optional()?;
        let mut channel: Channel = row
            .map(|r| serde_json::from_str(&r))
            .transpose()?
            .unwrap_or_default();
        if let Some(pending) = &channel.pending {
            let receipt = command_receipt(pending)?;
            if received == Some(&receipt) {
                channel.accepted = Some(receipt);
                channel.pending = None;
            } else if received != channel.accepted.as_ref() {
                return Err(StoreError::Conflict("worker execution receipt differs from accepted controller history; reconcile before dispatch".into()));
            }
        } else if received != channel.accepted.as_ref() {
            return Err(StoreError::Conflict("worker execution receipt differs from accepted controller history; reconcile before dispatch".into()));
        }
        if channel.pending.is_none() {
            let mut query = tx.prepare(
                "SELECT record FROM instances WHERE json_extract(record,'$.worker')=?1
                ORDER BY rowid",
            )?;
            let rows = query
                .query_map([node.to_string()], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            drop(query);
            for row in rows {
                let instance: Instance = serde_json::from_str(&row)?;
                let old = assignment(&tx, instance.id)?;
                let mut statement =
                    tx.prepare("SELECT record FROM attempt_history WHERE instance=?1")?;
                let mut attempts = statement
                    .query_map([instance.id.to_string()], |r| r.get::<_, String>(0))?
                    .map(|r| Ok(serde_json::from_str(&r?)?))
                    .collect::<Result<Vec<Attempt>, StoreError>>()?;
                drop(statement);
                attempts.push(Attempt {
                    id: instance.attempt,
                    instance: instance.id,
                    observed: instance.observed.clone(),
                });
                let collect = match old.as_ref().and_then(|a| a.collection.as_ref()) {
                    Some(collection) => collection.attempts.clone(),
                    None if instance.desired != DesiredState::Absent => {
                        super::retention::remote_candidates(&tx, &instance)?
                    }
                    None => Vec::new(),
                };
                let management = super::management::intents(&tx, instance.id)?;
                let hash = fingerprint(&instance, &attempts, &collect, &management)?;
                if old.as_ref().is_some_and(|a| a.fingerprint == hash) {
                    continue;
                }
                let sequence = channel
                    .accepted
                    .as_ref()
                    .map_or(0, |v| v.sequence.get())
                    .checked_add(1)
                    .filter(|v| *v <= i64::MAX as u64)
                    .and_then(NonZeroU64::new)
                    .ok_or_else(|| {
                        StoreError::Conflict("worker command sequence exhausted".into())
                    })?;
                let collection = old
                    .as_ref()
                    .and_then(|a| a.collection.as_ref())
                    .map(|g| g.command)
                    .unwrap_or(sequence);
                let entry = Assignment {
                    collection: (!collect.is_empty()).then(|| Collection {
                        command: collection,
                        attempts: collect.clone(),
                    }),
                    command: sequence,
                    fingerprint: hash,
                    observation: old.and_then(|a| a.observation),
                };
                tx.execute(
                    "INSERT INTO execution_assignments VALUES(?1,?2) ON CONFLICT(instance) DO
                    UPDATE SET record=excluded.record",
                    params![instance.id.to_string(), serde_json::to_string(&entry)?],
                )?;
                super::management::publish(&tx, instance.id, sequence)?;
                let command = Command {
                    management,
                    collect,
                    protocol: versions::CLUSTER,
                    sequence,
                    instance,
                    attempts,
                };
                if serde_json::to_vec(&command)?.len() > MAX_COMMAND_BYTES {
                    return Err(StoreError::Conflict(
                        "worker command exceeds its supported size".into(),
                    ));
                }
                channel.pending = Some(command);
                break;
            }
        }
        tx.execute(
            "INSERT INTO execution_channels VALUES(?1,?2) ON CONFLICT(node) DO UPDATE
            SET record=excluded.record",
            params![node.to_string(), serde_json::to_string(&channel)?],
        )?;
        tx.commit()?;
        Ok(channel.pending)
    }

    /// Apply facts only to the current assigned attempt. Receipt persistence is
    /// last: a crash before it repeats idempotent observation/completion writes.
    pub(crate) fn worker_observation(
        &mut self,
        node: NodeId,
        observation: &Observation,
    ) -> Result<(), StoreError> {
        let id = observation.instance.id;
        if observation.sequence.get() > i64::MAX as u64
            || observation.command_sequence.get() > i64::MAX as u64
        {
            return Err(StoreError::Conflict(
                "worker observation sequence exceeds its supported range".into(),
            ));
        }
        let channel: String = self.connection.query_row(
            "SELECT record FROM execution_channels WHERE node=?1",
            [node.to_string()],
            |r| r.get(0),
        )?;
        let channel: Channel = serde_json::from_str(&channel)?;
        if channel
            .accepted
            .as_ref()
            .is_none_or(|r| observation.command_sequence > r.sequence)
        {
            return Err(StoreError::Conflict(
                "worker observation precedes durable command acceptance".into(),
            ));
        }
        let current = self.get(&id.to_string())?;
        if current.worker != Some(node) {
            return Err(StoreError::Conflict(
                "worker observation belongs to another node".into(),
            ));
        }
        let mut assigned = assignment(&self.connection, id)?.ok_or_else(|| {
            StoreError::Conflict("worker observation has no accepted assignment".into())
        })?;
        let hash = crate::image::content_id(&serde_json::to_vec(observation)?);
        if let Some((sequence, digest, _)) = &assigned.observation {
            if observation.sequence < *sequence {
                return Ok(());
            }
            if observation.sequence == *sequence {
                if *digest != hash {
                    return Err(StoreError::Conflict(
                        "conflicting worker observation retry".into(),
                    ));
                }
                return Ok(());
            }
        }
        if observation.command_sequence > assigned.command {
            return Err(StoreError::Conflict(
                "worker observation refers to an unknown command".into(),
            ));
        }
        let terminal = matches!(
            observation.instance.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. } | ObservedState::Removed
        );
        let proof = observation.ownership.as_ref().is_some_and(|r| {
            r.instance == id && r.attempt == current.attempt && r.cleanup != CleanupState::Pending
        });
        if let Some(owner) = &observation.ownership
            && (owner.instance != id || owner.attempt != observation.instance.attempt)
        {
            return Err(StoreError::Conflict(
                "worker observation ownership mismatch".into(),
            ));
        }
        if observation.collected.len() > COLLECTION_BATCH {
            return Err(StoreError::Conflict("too many collection receipts".into()));
        }
        let mut collected = HashSet::new();
        let mut collection_updates = Vec::new();
        for proof in &observation.collected {
            if proof.instance != id
                || proof.cleanup != CleanupState::ResourcesRemoved
                || current.attempt == proof.attempt
                || current.previous_attempt == Some(proof.attempt)
                || !collected.insert(proof.attempt)
            {
                return Err(StoreError::Conflict(
                    "invalid historical cleanup receipt".into(),
                ));
            }
            let granted = assigned.collection.as_ref().is_some_and(|grant| {
                observation.command_sequence >= grant.command
                    && grant.attempts.contains(&proof.attempt)
            });
            if !granted
                && assigned
                    .collection
                    .as_ref()
                    .is_some_and(|grant| observation.command_sequence < grant.command)
            {
                continue;
            }
            let record: Option<String> = self
                .connection
                .query_row(
                    "SELECT record FROM attempt_history WHERE id=?1 AND instance=?2",
                    params![proof.attempt.to_string(), id.to_string()],
                    |r| r.get(0),
                )
                .optional()?;
            if !granted {
                if record.is_some()
                    || current.attempt == proof.attempt
                    || current.previous_attempt == Some(proof.attempt)
                {
                    return Err(StoreError::Conflict(
                        "historical cleanup was not granted".into(),
                    ));
                }
                continue;
            }
            collection_updates.push((
                proof.attempt,
                record
                    .map(|record| serde_json::from_str::<Attempt>(&record))
                    .transpose()?,
            ));
        }
        let management = super::management::validate_observations(
            &self.connection,
            node,
            id,
            observation.command_sequence,
            &observation.management,
        )?;
        if let Some(completion) = &observation.completion {
            completion.application.validate()?;
            completion.serial.validate()?;
        }
        if observation.command_sequence == assigned.command
            && observation.instance.attempt == current.attempt
            && (!terminal || proof)
        {
            if observation.instance.observed == ObservedState::Removed
                && !observation
                    .ownership
                    .as_ref()
                    .is_some_and(|r| r.cleanup == CleanupState::ResourcesRemoved)
            {
                return Err(StoreError::Conflict(
                    "worker removal has no resource cleanup proof".into(),
                ));
            }
            self.observe(id, current.attempt, observation.instance.observed.clone())?;
            if terminal && proof {
                self.observe_workspace_termination(id, current.attempt)?;
            }
            if let Some(completion) = &observation.completion {
                completion.application.validate()?;
                completion.serial.validate()?;
                if terminal && proof {
                    self.retain_remote_completion(id, current.attempt, completion)?;
                    self.begin_auto_remove(
                        id,
                        current.attempt,
                        &completion.application,
                        &completion.serial,
                    )?;
                }
            }
        }
        for (attempt, record) in collection_updates {
            if let Some(record) = record {
                self.prune_attempt(&record)?;
            }
            if let Some(grant) = &mut assigned.collection {
                grant.attempts.retain(|id| *id != attempt);
            }
        }
        if assigned
            .collection
            .as_ref()
            .is_some_and(|g| g.attempts.is_empty())
        {
            assigned.collection = None;
        }
        // Keep the original message digest for replay; tails live in the bounded log store.
        let mut retained = observation.clone();
        if let Some(completion) = &mut retained.completion {
            for log in [&mut completion.application, &mut completion.serial] {
                log.bytes.clear();
                log.start = log.end;
            }
        }
        assigned.observation = Some((observation.sequence, hash, retained));
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        super::management::apply_observations(&tx, &management)?;
        tx.execute(
            "UPDATE execution_assignments SET record=?1 WHERE instance=?2",
            params![serde_json::to_string(&assigned)?, id.to_string()],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn remote_restart_ready(&self, instance: &Instance) -> Result<bool, StoreError> {
        terminated(&self.connection, instance)
    }

    pub(crate) fn capture_remote_service_completion(
        &mut self,
        instance: &Instance,
    ) -> Result<bool, StoreError> {
        if !self.remote_restart_ready(instance)? {
            return Ok(false);
        }
        let Some(completion) = assignment(&self.connection, instance.id)?
            .and_then(|a| a.observation)
            .and_then(|(_, _, o)| o.completion)
        else {
            return Ok(false);
        };
        self.capture_service_completion(
            instance.id,
            instance.attempt,
            &self
                .remote_completion_log(instance.id, instance.attempt, false)?
                .unwrap_or(completion.application),
            &self
                .remote_completion_log(instance.id, instance.attempt, true)?
                .unwrap_or(completion.serial),
        )?;
        Ok(true)
    }

    pub(crate) fn remote_completion_ready(&self, instance: &Instance) -> Result<bool, StoreError> {
        Ok(self.remote_restart_ready(instance)?
            && assignment(&self.connection, instance.id)?
                .and_then(|a| a.observation)
                .is_some_and(|(_, _, o)| o.completion.is_some()))
    }
}

#[cfg(test)]
mod tests;

pub(super) fn terminated(connection: &Connection, instance: &Instance) -> Result<bool, StoreError> {
    Ok(assignment(connection, instance.id)?
        .and_then(|a| a.observation)
        .is_some_and(|(_, _, o)| {
            o.instance.attempt == instance.attempt
                && o.ownership.is_some_and(|p| {
                    p.instance == instance.id
                        && p.attempt == instance.attempt
                        && p.cleanup != CleanupState::Pending
                })
        }))
}
