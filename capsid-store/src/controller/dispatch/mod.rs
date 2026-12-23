pub(crate) mod departures;

use std::{
    collections::{BTreeSet, HashSet},
    io,
    num::NonZeroU64,
};

use capsid_authority::Changed;
use capsid_core::{
    is_default,
    units::{MIB, bytes_usize},
};
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    Attempt, AttemptId, DesiredState, Instance, InstanceId, NodeId, ObservedState, Validate,
    checkpoint::{Checkpoint, RestoreSource},
    execution::{COLLECTION_BATCH, Command, MAX_COMMAND_BYTES, Observation, Receipt},
    logs::LogStream,
    management::Intent,
    pool::Arm,
    time::UnixMillis,
    versions,
    worker::{CleanupState, WorkerRecord},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    OfflineDatabase,
    controller::{
        ControllerStore, checkpoints, failure,
        instances::{self, Capture},
        management, metering, pools, retention,
    },
    conversion::to_i64,
};

// What one poll carries to a worker.
const MAX_PENDING_COMMANDS: usize = 64;

const MAX_PENDING_BYTES: usize = bytes_usize(2 * MIB);

const LIST_REFERENCED_IMAGES: &str = "
    SELECT json_extract(record, '$.spec.image') FROM instances
    UNION
    SELECT json_extract(record, '$.state.resolved.image') FROM workload_sources
    WHERE json_extract(record, '$.state.kind') = 'ready'
    UNION
    SELECT json_extract(record, '$.sandbox.image') FROM sandbox_pools WHERE name IS NOT NULL
    UNION
    SELECT json_extract(record, '$.sandbox.image') FROM durable_classes
    WHERE state <> 'removed'
    UNION
    SELECT json_extract(record, '$.sandbox.image') FROM function_revisions
    UNION
    SELECT image FROM image_names";

const LIST_INSTANCES_ON_WORKER: &str = "SELECT id FROM instances WHERE node = ?1 ORDER BY rowid";

const PUT_ASSIGNMENT: &str = "
    INSERT INTO execution_assignments (instance, record) VALUES (?1, ?2)
    ON CONFLICT(instance) DO UPDATE SET record = excluded.record";

const PUT_CHANNEL: &str = "
    INSERT INTO execution_channels (node, record) VALUES (?1, ?2)
    ON CONFLICT(node) DO UPDATE SET record = excluded.record";

const EXECUTION_ASSIGNMENT_BY_INSTANCE: &str =
    "SELECT record FROM execution_assignments WHERE instance = ?1";

const EXECUTION_CHANNEL_BY_NODE: &str = "SELECT record FROM execution_channels WHERE node = ?1";

const DELETE_EXECUTION_ASSIGNMENT_BY_INSTANCE: &str =
    "DELETE FROM execution_assignments WHERE instance = ?1";

const DELETE_ATTEMPT_HISTORY_BY_INSTANCE: &str = "DELETE FROM attempt_history WHERE instance = ?1";

const LIST_ATTEMPT_HISTORY: &str = "SELECT record FROM attempt_history WHERE instance = ?1";

const ATTEMPT_HISTORY_BY_ID: &str =
    "SELECT record FROM attempt_history WHERE id = ?1 AND instance = ?2";

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Channel {
    accepted: Option<Receipt>,

    // Commands the worker hasn't accepted yet, in the order of their
    // sequence, which follows `accepted` without a gap.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending: Vec<Command>,

    // Set by a restore: the next poll takes the worker's receipt as accepted,
    // since the worker may have accepted commands after the snapshot.
    #[serde(default, skip_serializing_if = "is_default")]
    adopt: bool,

    // The worker outlived a restore, so it may run instances the restored
    // controller never made.
    #[serde(default, skip_serializing_if = "is_default")]
    restored: bool,

    // Those instances, which the worker stops.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    strays: BTreeSet<InstanceId>,

    // The worker reports an instance only when it changes, so after a
    // restore the next poll asks it to report every one again.
    #[serde(default, skip_serializing_if = "is_default")]
    resend: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Assignment {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    collection: Option<Collection>,

    command: NonZeroU64,

    fingerprint: String,

    observation: Option<Observed>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Observed {
    sequence: NonZeroU64,

    digest: String,

    observation: Observation,
}

pub struct RecoveryOwnership {
    pub ownership: Option<WorkerRecord>,

    pub collection: Vec<AttemptId>,
}

struct CollectedAttempt {
    attempt: AttemptId,

    history: Option<Attempt>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Collection {
    command: NonZeroU64,

    attempts: Vec<AttemptId>,
}

struct Extras {
    management: Vec<Intent>,

    checkpoints: Vec<Checkpoint>,

    restore: Option<RestoreSource>,

    arm: Option<Arm>,
}

// What a worker should know of an instance.
struct Order {
    instance: Instance,

    attempts: Vec<Attempt>,

    collect: Vec<AttemptId>,

    extras: Extras,
}

fn fingerprint(order: &Order) -> io::Result<String> {
    let Order {
        instance,
        attempts,
        collect,
        extras,
    } = order;
    let mut ids = attempts
        .iter()
        .map(|attempt| attempt.id)
        .collect::<Vec<_>>();
    ids.sort_unstable();
    let base = ContentDigest::of(&serde_json::to_vec(&(
        instance.id,
        instance.attempt,
        instance.previous_attempt,
        &instance.startup_workspaces,
        &instance.spec,
        instance.desired,
        instance.operation,
        instance.publisher,
        &instance.handover,
        &instance.fault,
        ids,
        collect,
    ))?)
    .hex()
    .to_owned();
    if extras.management.is_empty()
        && extras.checkpoints.is_empty()
        && extras.restore.is_none()
        && extras.arm.is_none()
    {
        Ok(base)
    } else {
        Ok(ContentDigest::of(&serde_json::to_vec(&(
            base,
            &extras.management,
            &extras.checkpoints,
            &extras.restore,
            &extras.arm,
        ))?)
        .hex()
        .to_owned())
    }
}

fn assignment(connection: &Connection, id: InstanceId) -> Result<Option<Assignment>> {
    records::get(connection, EXECUTION_ASSIGNMENT_BY_INSTANCE, [id])
}

fn put_assignment(connection: &Connection, id: InstanceId, assignment: &Assignment) -> Result<()> {
    records::execute(
        connection,
        PUT_ASSIGNMENT,
        params![id, records::encode(assignment)?],
    )?;
    Ok(())
}

// Takes a worker's accepted sequence as the base of its assignments and
// clears their fingerprints, so each instance gets a new command after it.
fn adopt(connection: &Connection, node: NodeId, accepted: NonZeroU64) -> Result<()> {
    for id in records::values::<InstanceId>(connection, LIST_INSTANCES_ON_WORKER, [node])? {
        if let Some(mut entry) = assignment(connection, id)? {
            entry.command = entry.command.max(accepted);
            entry.fingerprint.clear();
            put_assignment(connection, id, &entry)?;
        }
    }
    departures::adopt(connection, node, accepted)
}

fn channel(connection: &Connection, node: NodeId) -> Result<Option<Channel>> {
    records::get(connection, EXECUTION_CHANNEL_BY_NODE, [node])
}

pub(crate) fn recovery_ownership(
    connection: &Connection,
    instance: &Instance,
) -> Result<RecoveryOwnership> {
    let Some(assignment) = assignment(connection, instance.id)? else {
        return Ok(RecoveryOwnership {
            ownership: None,
            collection: Vec::new(),
        });
    };
    let ownership = assignment
        .observation
        .and_then(|Observed { observation, .. }| {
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
    Ok(RecoveryOwnership {
        ownership,
        collection: assignment
            .collection
            .map_or_else(Vec::new, |collection| collection.attempts),
    })
}

impl ControllerStore {
    pub fn referenced_images(&self) -> Result<BTreeSet<ContentDigest>> {
        let images: Vec<Option<String>> =
            records::values(&self.connection, LIST_REFERENCED_IMAGES, [])?;
        images
            .into_iter()
            .flatten()
            .map(|image| {
                image.parse::<ContentDigest>().map_err(|error| {
                    StoreError::corrupt("a record names its image by something other than a digest")
                        .with_source(error)
                })
            })
            .collect()
    }

    pub fn accepted_execution_instance(
        &self,
        node: NodeId,
        id: InstanceId,
        attempt: AttemptId,
        command: NonZeroU64,
    ) -> Result<Instance> {
        let instance = self.find_instance(id)?;
        if instance.worker != node
            || instance.attempt != attempt
            || instance.desired != DesiredState::Running
        {
            return Err(StoreError::conflict(
                "execution does not belong to the current running worker attempt",
            ));
        }

        let assignment = assignment(&self.connection, id)?
            .ok_or_else(|| StoreError::conflict("execution has no assignment"))?;
        let channel = channel(&self.connection, node)?.unwrap_or_default();
        if assignment.command != command
            || channel
                .accepted
                .as_ref()
                .is_none_or(|accepted| accepted.sequence < command)
        {
            return Err(StoreError::busy(
                "execution is waiting for the current command acknowledgement",
            ));
        }
        Ok(instance)
    }

    // Instances a worker runs that this controller, restored from an older
    // snapshot, never made.
    pub fn worker_strays(&self, node: NodeId) -> Result<Vec<InstanceId>> {
        Ok(channel(&self.connection, node)?
            .map_or_default(|channel| channel.strays.into_iter().collect()))
    }

    // Whether the worker should report every instance again; a restored
    // channel asks once.
    pub fn take_worker_resend(&mut self, node: NodeId) -> Result<bool> {
        let Some(mut channel) = channel(&self.connection, node)? else {
            return Ok(false);
        };
        if !channel.resend || channel.adopt {
            return Ok(false);
        }

        channel.resend = false;
        let tx = self.connection.write()?;
        put_channel(&tx, node, &channel)?;
        tx.commit()?;
        Ok(true)
    }

    // The commands a worker has yet to accept, with new ones for the instances
    // that changed since the last call.
    pub fn worker_commands(
        &mut self,
        node: NodeId,
        received: Option<&Receipt>,
    ) -> Result<Vec<Command>> {
        let commits = self.connection.commits();
        let work = commits.take_work(node);
        match self.advance_channel(node, received, work) {
            Ok((pending, rest)) => {
                commits.return_work(node, rest);
                Ok(pending)
            }
            Err(error) => {
                commits.return_work(node, Changed::All);
                Err(error)
            }
        }
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn worker_command(
        &mut self,
        node: NodeId,
        received: Option<&Receipt>,
    ) -> Result<Option<Command>> {
        Ok(self.worker_commands(node, received)?.into_iter().next())
    }

    // Records the commands a worker accepted, which its reports refer to.
    pub fn worker_receipt(&mut self, node: NodeId, received: Option<&Receipt>) -> Result<()> {
        let mut current = channel(&self.connection, node)?.unwrap_or_default();
        // A poll with a newer receipt can overtake the report that carries this
        // one. A worker that lost its journal is refused at its next poll.
        let sequence = |receipt: Option<&Receipt>| receipt.map(|receipt| receipt.sequence);
        if current.adopt
            || sequence(received) < sequence(current.accepted.as_ref())
            || !current.receive(received)?
        {
            return Ok(());
        }

        let tx = self.connection.write()?;
        put_channel(&tx, node, &current)?;
        tx.commit()
    }

    fn advance_channel(
        &mut self,
        node: NodeId,
        received: Option<&Receipt>,
        work: Changed<InstanceId>,
    ) -> Result<(Vec<Command>, Changed<InstanceId>)> {
        let mut current = channel(&self.connection, node)?.unwrap_or_default();
        let adopted = current.adopt;
        let accepted = if adopted {
            current.pending.clear();
            current.adopt = false;
            match received {
                Some(_) => current.accepted = received.cloned(),
                None => {
                    current.receive(None)?;
                }
            }
            true
        } else {
            current.receive(received)?
        };
        let work = if adopted { Changed::All } else { work };
        if !accepted && work.is_empty() {
            return Ok((current.pending, work));
        }

        let tx = self.connection.write()?;
        if adopted && let Some(received) = received {
            adopt(&tx, node, received.sequence)?;
        }

        let (issued, rest) = issue(&tx, node, &mut current, work)?;
        if accepted || issued {
            put_channel(&tx, node, &current)?;
            tx.commit()?;
        }
        Ok((current.pending, rest))
    }

    pub fn worker_observation(
        &mut self,
        node: NodeId,
        observation: &Observation,
        now: UnixMillis,
    ) -> Result<()> {
        let id = observation.instance.id;
        check_sequences(observation)?;
        check_accepted(&self.connection, node, observation)?;
        let current = match instances::find(&self.connection, id) {
            // The reaper deleted the instance a day after its removal; a
            // worker repeating that removal tells nothing new.
            Err(error)
                if error.is_not_found()
                    && observation.instance.observed == ObservedState::Removed =>
            {
                return Ok(());
            }
            Err(error) if error.is_not_found() => return self.observe_stray(node, observation),
            current => current?,
        };
        if current.worker != node {
            if self.observe_departure(node, observation, now)? {
                return Ok(());
            }
            // A controller restored from before the instance came here.
            return self.observe_stray(node, observation);
        }

        let mut assigned = assignment(&self.connection, id)?
            .ok_or_else(|| StoreError::conflict("worker observation has no accepted assignment"))?;
        let digest = observation_digest(observation)?;
        if replayed(&assigned, observation, &digest)? {
            return Ok(());
        }

        if observation.command_sequence > assigned.command {
            return Err(StoreError::conflict(
                "worker observation refers to an unknown command",
            ));
        }

        let proof = check_ownership(observation, &current)?;
        let collected = collected_attempts(&self.connection, observation, &current, &assigned)?;
        let management = management::observed_leases(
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
        {
            self.observe_current(observation, &current, proof, now)?;
        }

        self.prune_collected(&mut assigned, collected, now)?;
        assigned.observation = Some(Observed {
            sequence: observation.sequence,
            digest,
            observation: without_log_tails(observation),
        });
        let tx = self.connection.write()?;
        management::apply_observations(&tx, &management)?;
        checkpoints::observe_worker(&tx, id, &observation.checkpoints, now)?;
        pools::observe_lease(&tx, id, observation.lease.as_ref())?;
        if let Some(span) = observation.held
            && observation.instance.attempt == current.attempt
        {
            metering::observe(&tx, &current, span)?;
        }

        put_assignment(&tx, id, &assigned)?;
        tx.commit()
    }

    // An instance made after the snapshot this controller was restored
    // from: the worker stops it when the reply names it.
    fn observe_stray(&mut self, node: NodeId, observation: &Observation) -> Result<()> {
        let id = observation.instance.id;
        let mut channel = channel(&self.connection, node)?.unwrap_or_default();
        if !channel.restored {
            return Err(StoreError::conflict(format!(
                "instance {id} does not belong to this worker"
            )));
        }

        let changed = match observation.instance.observed {
            ObservedState::Pending { .. } | ObservedState::Running { .. } => {
                channel.strays.insert(id)
            }
            _ => channel.strays.remove(&id),
        };
        if changed {
            let tx = self.connection.write()?;
            put_channel(&tx, node, &channel)?;
            tx.commit()?;
        }
        Ok(())
    }

    // Prunes the attempts a worker collected and drops them from the
    // assignment's collection grant.
    fn prune_collected(
        &mut self,
        assigned: &mut Assignment,
        collected: Vec<CollectedAttempt>,
        now: UnixMillis,
    ) -> Result<()> {
        for collected in collected {
            if let Some(history) = &collected.history {
                self.prune_attempt(history, now)?;
            }
            if let Some(grant) = &mut assigned.collection {
                grant.attempts.retain(|id| *id != collected.attempt);
            }
        }

        if assigned
            .collection
            .as_ref()
            .is_some_and(|grant| grant.attempts.is_empty())
        {
            assigned.collection = None;
        }
        Ok(())
    }

    fn observe_current(
        &mut self,
        observation: &Observation,
        current: &Instance,
        proof: bool,
        now: UnixMillis,
    ) -> Result<()> {
        let id = current.id;
        let observed = &observation.instance.observed;
        let terminal = observed.ended() || *observed == ObservedState::Removed;
        if terminal && !proof {
            return Ok(());
        }

        if observation.instance.observed == ObservedState::Removed
            && !observation
                .ownership
                .as_ref()
                .is_some_and(|ownership| ownership.cleanup == CleanupState::ResourcesRemoved)
        {
            return Err(StoreError::conflict(
                "worker removal has no resource cleanup proof",
            ));
        }

        self.observe_instance(
            id,
            current.attempt,
            observation.instance.observed.clone(),
            now,
        )?;
        if terminal {
            self.observe_workspace_termination(id, current.attempt)?;
        }

        if let Some(completion) = &observation.completion
            && terminal
        {
            self.retain_remote_completion(id, current.attempt, completion)?;
            self.begin_auto_remove(
                id,
                current.attempt,
                &completion.application,
                &completion.serial,
                now,
            )?;
        }
        Ok(())
    }

    // Plays the worker's report that the attempt ended and its resources went.
    #[cfg(any(test, feature = "testing"))]
    pub fn end_attempt(
        &mut self,
        instance: &Instance,
        observed: ObservedState,
        now: UnixMillis,
    ) -> Result<()> {
        use capsid_model::time::BootId;

        self.observe_instance(instance.id, instance.attempt, observed.clone(), now)?;
        let sequence = NonZeroU64::MIN;
        let tx = self.connection.write()?;
        let entry = Assignment {
            collection: None,
            command: sequence,
            fingerprint: String::new(),
            observation: Some(Observed {
                sequence,
                digest: String::new(),
                observation: Observation {
                    management: Vec::new(),
                    checkpoints: Vec::new(),
                    lease: None,
                    collected: Vec::new(),
                    sequence,
                    command_sequence: sequence,
                    instance: instance.clone(),
                    ownership: Some(WorkerRecord {
                        instance: instance.id,
                        attempt: instance.attempt,
                        host_boot_id: BootId::new(),
                        supervisor: None,
                        observed,
                        cleanup: CleanupState::ResourcesRemoved,
                    }),
                    held: None,
                    completion: Some(Default::default()),
                },
            }),
        };
        put_assignment(&tx, instance.id, &entry)?;
        tx.commit()
    }

    pub fn restart_ready(&self, instance: &Instance) -> Result<bool> {
        terminated(&self.connection, instance)
    }

    pub fn capture_service_completion(
        &mut self,
        instance: &Instance,
        now: UnixMillis,
    ) -> Result<bool> {
        if !self.restart_ready(instance)? {
            return Ok(false);
        }

        let completion = assignment(&self.connection, instance.id)?
            .and_then(|assignment| assignment.observation)
            .and_then(|observed| observed.observation.completion);
        // A lost worker never sends its logs; the service keeps what reached
        // the controller.
        let completion = match completion {
            Some(completion) => completion,
            None if failure::lost(&self.connection, instance.worker)? => Default::default(),
            None => return Ok(false),
        };
        self.capture_completion(
            instance.id,
            instance.attempt,
            &self
                .get_remote_completion_log(instance.id, instance.attempt, LogStream::Application)?
                .unwrap_or(completion.application),
            &self
                .get_remote_completion_log(instance.id, instance.attempt, LogStream::Serial)?
                .unwrap_or(completion.serial),
            Capture::Service,
            now,
        )?;
        Ok(true)
    }

    pub fn completion_ready(&self, instance: &Instance) -> Result<bool> {
        // A lost worker never reports the completion logs.
        if failure::lost(&self.connection, instance.worker)? {
            return Ok(true);
        }

        Ok(self.restart_ready(instance)?
            && assignment(&self.connection, instance.id)?
                .and_then(|assignment| assignment.observation)
                .is_some_and(|observed| observed.observation.completion.is_some()))
    }
}

pub(crate) fn terminated(connection: &Connection, instance: &Instance) -> Result<bool> {
    // One that arrived ended before it left the other worker.
    if instance.arrived || failure::lost(connection, instance.worker)? {
        return Ok(true);
    }

    Ok(assignment(connection, instance.id)?
        .and_then(|assignment| assignment.observation)
        .is_some_and(|Observed { observation, .. }| {
            observation.instance.attempt == instance.attempt
                && observation.ownership.is_some_and(|ownership| {
                    ownership.instance == instance.id
                        && ownership.attempt == instance.attempt
                        && ownership.cleanup != CleanupState::Pending
                })
        }))
}

impl Channel {
    // Takes the worker's newest receipt, which covers every command before
    // it. Returns whether it accepted anything new.
    fn receive(&mut self, received: Option<&Receipt>) -> Result<bool> {
        if received == self.accepted.as_ref() {
            return Ok(false);
        }

        for (index, command) in self.pending.iter().enumerate() {
            if received == Some(&command.receipt()?) {
                self.accepted = received.cloned();
                self.pending.drain(..=index);
                return Ok(true);
            }
        }
        Err(StoreError::conflict(
            "worker execution receipt differs from accepted controller history; reconcile before dispatch",
        ))
    }

    fn last_sequence(&self) -> u64 {
        self.pending
            .last()
            .map(|command| command.sequence)
            .or_else(|| self.accepted.as_ref().map(|accepted| accepted.sequence))
            .map_or(0, NonZeroU64::get)
    }
}

fn put_channel(connection: &Connection, node: NodeId, channel: &Channel) -> Result<()> {
    records::execute(
        connection,
        PUT_CHANNEL,
        params![node, records::encode(channel)?],
    )?;
    Ok(())
}

// Adds a command for each changed instance, up to what one poll carries.
// Returns whether it added any, and the instances left for a later poll.
fn issue(
    connection: &Connection,
    node: NodeId,
    channel: &mut Channel,
    work: Changed<InstanceId>,
) -> Result<(bool, Changed<InstanceId>)> {
    let changed: Vec<InstanceId> = match work {
        Changed::All => records::values(connection, LIST_INSTANCES_ON_WORKER, [node])?
            .into_iter()
            .chain(departures::departed(connection, node)?)
            .collect(),
        Changed::Only(changed) => changed.into_iter().collect(),
    };
    let mut bytes = 0;
    for command in &channel.pending {
        bytes += serde_json::to_vec(command)?.len();
    }

    let (mut issued, mut rest) = (false, Changed::default());
    for id in changed {
        // A worker accepts one command of an instance before it gets the next.
        let waiting = channel
            .pending
            .iter()
            .any(|command| command.instance.id == id);
        if waiting
            || channel.pending.len() >= MAX_PENDING_COMMANDS
            || bytes + MAX_COMMAND_BYTES > MAX_PENDING_BYTES
        {
            rest.add(id);
            continue;
        }

        let last = channel.last_sequence();
        let command = match instances::get(connection, id)? {
            Some(instance) if instance.worker == node => next_command(connection, last, instance)?,
            _ => departures::next_command(connection, last, node, id)?,
        };
        if let Some(command) = command {
            bytes += serde_json::to_vec(&command)?.len();
            channel.pending.push(command);
            issued = true;
        }
    }
    Ok((issued, rest))
}

fn next_command(connection: &Connection, last: u64, instance: Instance) -> Result<Option<Command>> {
    // The worker has nothing of it until it starts there or goes.
    if instance.arrived && instance.desired == DesiredState::Stopped {
        return Ok(None);
    }

    let old = assignment(connection, instance.id)?;
    let mut attempts: Vec<Attempt> =
        records::list(connection, LIST_ATTEMPT_HISTORY, [instance.id])?;
    attempts.push(Attempt {
        id: instance.attempt,
        instance: instance.id,
        observed: instance.observed.clone(),
    });
    let collect = match old
        .as_ref()
        .and_then(|assignment| assignment.collection.as_ref())
    {
        Some(collection) => collection.attempts.clone(),
        None if instance.desired != DesiredState::Absent => {
            retention::remote_candidates(connection, &instance)?
        }
        None => Vec::new(),
    };
    let management = management::intents(connection, instance.id)?;
    let checkpoints = checkpoints::worker_work(connection, instance.id, instance.worker)?;
    let restore = checkpoints::restore_source(connection, instance.id, instance.attempt)?;
    let arm = pools::arm(connection, instance.id)?;
    let id = instance.id;
    let order = Order {
        instance,
        attempts,
        collect,
        extras: Extras {
            management,
            checkpoints,
            restore,
            arm,
        },
    };
    let Some((command, entry)) = compose(last, old, order)? else {
        return Ok(None);
    };
    put_assignment(connection, id, &entry)?;
    management::publish(connection, id, command.sequence)?;
    Ok(Some(command))
}

// The command that brings a worker from what `old` told it to `order`, if
// anything changed.
fn compose(
    last: u64,
    old: Option<Assignment>,
    order: Order,
) -> Result<Option<(Command, Assignment)>> {
    let hash = fingerprint(&order)?;
    if old
        .as_ref()
        .is_some_and(|assignment| assignment.fingerprint == hash)
    {
        return Ok(None);
    }

    let sequence = NonZeroU64::new(records::next_sequence(last, "worker command sequence")?)
        .ok_or_else(|| StoreError::corrupt("stored worker command sequence is corrupt"))?;
    let collection = old
        .as_ref()
        .and_then(|assignment| assignment.collection.as_ref())
        .map_or(sequence, |collection| collection.command);
    let entry = Assignment {
        collection: (!order.collect.is_empty()).then(|| Collection {
            command: collection,
            attempts: order.collect.clone(),
        }),
        command: sequence,
        fingerprint: hash,
        observation: old.and_then(|assignment| assignment.observation),
    };
    let command = Command {
        management: order.extras.management,
        checkpoints: order.extras.checkpoints,
        restore: order.extras.restore,
        arm: order.extras.arm,
        collect: order.collect,
        protocol: versions::CLUSTER_PROTOCOL,
        sequence,
        instance: order.instance,
        attempts: order.attempts,
    };
    if serde_json::to_vec(&command)?.len() > MAX_COMMAND_BYTES {
        return Err(StoreError::conflict(
            "worker command exceeds its supported size",
        ));
    }
    Ok(Some((command, entry)))
}

fn observation_digest(observation: &Observation) -> Result<String> {
    Ok(ContentDigest::of(&serde_json::to_vec(observation)?)
        .hex()
        .to_owned())
}

fn replayed(assigned: &Assignment, observation: &Observation, digest: &str) -> Result<bool> {
    let Some(previous) = &assigned.observation else {
        return Ok(false);
    };
    if observation.sequence < previous.sequence {
        return Ok(true);
    }

    if observation.sequence == previous.sequence {
        if previous.digest != digest {
            return Err(StoreError::conflict("conflicting worker observation retry"));
        }
        return Ok(true);
    }
    Ok(false)
}

fn check_ownership(observation: &Observation, current: &Instance) -> Result<bool> {
    let id = current.id;
    let proof = observation.ownership.as_ref().is_some_and(|ownership| {
        ownership.instance == id
            && ownership.attempt == current.attempt
            && ownership.cleanup != CleanupState::Pending
    });
    if let Some(owner) = &observation.ownership
        && (owner.instance != id || owner.attempt != observation.instance.attempt)
    {
        return Err(StoreError::conflict(
            "worker observation ownership mismatch",
        ));
    }

    if observation.collected.len() > COLLECTION_BATCH {
        return Err(StoreError::conflict("too many collection receipts"));
    }
    Ok(proof)
}

fn collected_attempts(
    connection: &Connection,
    observation: &Observation,
    current: &Instance,
    assigned: &Assignment,
) -> Result<Vec<CollectedAttempt>> {
    let id = current.id;
    let mut seen = HashSet::new();
    let mut collected = Vec::new();
    for proof in &observation.collected {
        if proof.instance != id
            || proof.cleanup != CleanupState::ResourcesRemoved
            || current.attempt == proof.attempt
            || current.previous_attempt == Some(proof.attempt)
            || !seen.insert(proof.attempt)
        {
            return Err(StoreError::invalid("invalid historical cleanup receipt"));
        }

        let granted = assigned.collection.as_ref().is_some_and(|grant| {
            observation.command_sequence >= grant.command && grant.attempts.contains(&proof.attempt)
        });
        if !granted
            && assigned
                .collection
                .as_ref()
                .is_some_and(|grant| observation.command_sequence < grant.command)
        {
            continue;
        }

        let history: Option<Attempt> = records::get(
            connection,
            ATTEMPT_HISTORY_BY_ID,
            params![proof.attempt, id],
        )?;
        if !granted {
            if history.is_some()
                || current.attempt == proof.attempt
                || current.previous_attempt == Some(proof.attempt)
            {
                return Err(StoreError::conflict("historical cleanup was not granted"));
            }

            continue;
        }

        collected.push(CollectedAttempt {
            attempt: proof.attempt,
            history,
        });
    }
    Ok(collected)
}

// A sequence is never bound to SQL, so nothing else refuses one past the range
// the stored assignments and their comparisons support.
fn check_sequences(observation: &Observation) -> Result<()> {
    to_i64(observation.sequence.get(), "worker observation sequence")?;
    to_i64(
        observation.command_sequence.get(),
        "worker observation command sequence",
    )?;
    Ok(())
}

// Keep the original message digest for replay; tails live in the bounded log store.
fn without_log_tails(observation: &Observation) -> Observation {
    let mut retained = observation.clone();
    if let Some(completion) = &mut retained.completion {
        for log in [&mut completion.application, &mut completion.serial] {
            log.bytes.clear();
            log.start = log.end;
        }
    }
    retained
}

fn check_accepted(connection: &Connection, node: NodeId, observation: &Observation) -> Result<()> {
    let channel = channel(connection, node)?
        .ok_or_else(|| StoreError::conflict("the worker was never given a command"))?;
    if channel
        .accepted
        .as_ref()
        .is_none_or(|accepted| observation.command_sequence > accepted.sequence)
    {
        return Err(StoreError::conflict(
            "worker observation precedes durable command acceptance",
        ));
    }
    Ok(())
}

impl OfflineDatabase {
    pub fn recovery_ownership(&self, instance: &Instance) -> Result<RecoveryOwnership> {
        recovery_ownership(self.connection(), instance)
    }
}

#[cfg(test)]
mod tests;
