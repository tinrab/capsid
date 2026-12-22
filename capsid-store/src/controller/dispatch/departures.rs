use std::num::NonZeroU64;

use capsid_database::{Result, StoreError, records};
use capsid_model::{
    Attempt, DesiredState, Instance, InstanceId, NodeId, ObservedState,
    checkpoint::{Checkpoint, State},
    execution::{Command, Observation},
    time::UnixMillis,
    worker::CleanupState,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    OfflineDatabase,
    controller::{
        ControllerStore, checkpoints,
        dispatch::{
            ATTEMPT_HISTORY_BY_INSTANCE, Assignment, DELETE_ATTEMPT_HISTORY_BY_INSTANCE,
            DELETE_EXECUTION_ASSIGNMENT_BY_INSTANCE, Extras, Observed, Order, PUT_ASSIGNMENT,
            assignment, compose, observation_digest, replayed, terminated, without_log_tails,
        },
        failure,
        instances::{self, INSERT_ATTEMPT_HISTORY, update_instance},
        management,
        saves::takeover::lapsed,
    },
};

const DEPARTURE: &str = "SELECT record FROM departures WHERE instance = ?1 AND node = ?2";

const OF_INSTANCE: &str = "SELECT record FROM departures WHERE instance = ?1 ORDER BY node";

const FROM_NODE: &str = "SELECT record FROM departures WHERE node = ?1 ORDER BY instance";

const ALL: &str = "SELECT record FROM departures ORDER BY instance, node";

const PUT: &str = "
    INSERT INTO departures (instance, node, record) VALUES (?1, ?2, ?3)
    ON CONFLICT(instance, node) DO UPDATE SET record = excluded.record";

const DELETE: &str = "DELETE FROM departures WHERE instance = ?1 AND node = ?2";

const DELETE_FROM_NODE: &str = "DELETE FROM departures WHERE node = ?1";

// What a worker still has of an instance that another worker runs now. It
// keeps everything until the instance has landed there.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Departure {
    // As it was when it left, which is what the worker knows.
    instance: Instance,

    // Its attempts before that one.
    history: Vec<Attempt>,

    assignment: Option<Assignment>,

    // The instance has landed, so this worker removes what it has.
    released: bool,

    // The worker reported that it did.
    removed: bool,

    // Checkpoints that the instance took along, whose files here go too.
    discarded: Vec<Checkpoint>,
}

impl Departure {
    fn node(&self) -> NodeId {
        self.instance.worker
    }

    fn save(&self, tx: &Connection) -> Result<()> {
        records::execute(
            tx,
            PUT,
            params![self.instance.id, self.node(), records::encode(self)?],
        )?;
        Ok(())
    }

    // Forgets the departure once the worker has nothing of the instance.
    fn settle(&self, tx: &Connection) -> Result<()> {
        if self.removed
            && self.discarded.is_empty()
            && !checkpoints::held(tx, self.instance.id, self.node())?
        {
            records::execute(tx, DELETE, params![self.instance.id, self.node()])?;
            return Ok(());
        }
        self.save(tx)
    }
}

fn get(connection: &Connection, instance: InstanceId, node: NodeId) -> Result<Option<Departure>> {
    records::get(connection, DEPARTURE, params![instance, node])
}

// The instances that left `node` and still have something there.
pub(crate) fn departed(connection: &Connection, node: NodeId) -> Result<Vec<InstanceId>> {
    let departures: Vec<Departure> = records::list(connection, FROM_NODE, [node])?;
    Ok(departures
        .into_iter()
        .map(|departure| departure.instance.id)
        .collect())
}

// Does for the instances that left `node` what `dispatch::adopt` does for those
// that are on it.
pub(crate) fn adopt(tx: &Connection, node: NodeId, accepted: NonZeroU64) -> Result<()> {
    for mut departure in records::list::<Departure>(tx, FROM_NODE, [node])? {
        if let Some(entry) = &mut departure.assignment {
            entry.command = entry.command.max(accepted);
            entry.fingerprint.clear();
            departure.save(tx)?;
        }
    }
    Ok(())
}

// The workers an instance can't come back to until they removed what it left.
pub(crate) fn clearing(connection: &Connection, instance: InstanceId) -> Result<Vec<NodeId>> {
    let departures: Vec<Departure> = records::list(connection, OF_INSTANCE, [instance])?;
    Ok(departures
        .into_iter()
        .filter(|departure| !departure.removed || !departure.discarded.is_empty())
        .map(|departure| departure.node())
        .collect())
}

// The worker that takes an instance back if it doesn't land.
pub(crate) fn origin(connection: &Connection, instance: InstanceId) -> Result<Option<Instance>> {
    let departures: Vec<Departure> = records::list(connection, OF_INSTANCE, [instance])?;
    Ok(departures
        .into_iter()
        .find(|departure| !departure.released)
        .map(|departure| departure.instance))
}

pub(crate) fn forget_worker(tx: &Connection, node: NodeId) -> Result<()> {
    records::execute(tx, DELETE_FROM_NODE, [node])?;
    Ok(())
}

// Takes what the controller knows of an instance's attempts on its worker away
// from the instance, as it leaves.
fn depart(tx: &Connection, instance: &Instance, released: bool) -> Result<Departure> {
    let history = records::list(tx, ATTEMPT_HISTORY_BY_INSTANCE, [instance.id])?;
    let assignment = assignment(tx, instance.id)?;
    records::execute(tx, DELETE_EXECUTION_ASSIGNMENT_BY_INSTANCE, [instance.id])?;
    records::execute(tx, DELETE_ATTEMPT_HISTORY_BY_INSTANCE, [instance.id])?;
    Ok(Departure {
        instance: instance.clone(),
        history,
        assignment: assignment.map(|assignment| Assignment {
            collection: None,
            ..assignment
        }),
        released,
        removed: false,
        discarded: Vec::new(),
    })
}

// Gives an ended instance to another worker under its own ID, where it starts
// with nothing but what was copied there. The worker it leaves keeps its files
// until `release`.
pub(crate) fn hand_over(tx: &Connection, id: InstanceId, node: NodeId) -> Result<Instance> {
    let instance = instances::find(tx, id)?;
    if !terminated(tx, &instance)? {
        return Err(StoreError::busy(
            "the instance's last attempt has not ended on its worker",
        ));
    }
    leave(tx, instance, node)
}

// The same for an instance whose worker is gone, where its last attempt may run
// no longer than its lease, which is over.
pub(crate) fn take_over(tx: &Connection, id: InstanceId, node: NodeId) -> Result<Instance> {
    let instance = instances::find(tx, id)?;
    if !lapsed(tx, &instance)? {
        return Err(StoreError::busy("the instance may run on its worker"));
    }
    leave(tx, instance, node)
}

fn leave(tx: &Connection, mut instance: Instance, node: NodeId) -> Result<Instance> {
    let id = instance.id;
    if clearing(tx, id)?.contains(&node) {
        return Err(StoreError::busy(
            "the worker still removes what the instance left there",
        ));
    }

    records::execute(tx, DELETE, params![id, node])?;
    let departure = depart(tx, &instance, false)?;
    // A lost worker has nothing to clean up.
    if !failure::lost(tx, instance.worker)? {
        departure.save(tx)?;
    }

    instance.worker = node;
    instance.previous_attempt = None;
    instance.arrived = true;
    update_instance(tx, &instance)?;
    Ok(instance)
}

// Undoes `hand_over` for an instance that did not land: the worker it left
// takes it back as it was, and the other one removes what it made.
pub(crate) fn hand_back(tx: &Connection, id: InstanceId) -> Result<Instance> {
    let mut instance = instances::find(tx, id)?;
    let origin = origin(tx, id)?
        .ok_or_else(|| StoreError::conflict("the worker that the instance left is gone"))?;
    let departure = get(tx, id, origin.worker)?
        .ok_or_else(|| StoreError::corrupt("a departure is not stored under its worker"))?;
    if !terminated(tx, &instance)? && !lapsed(tx, &instance)? {
        return Err(StoreError::busy(
            "the instance's last attempt has not ended on its worker",
        ));
    }

    records::execute(tx, DELETE, params![id, origin.worker])?;
    let left = depart(tx, &instance, true)?;
    if !instance.arrived && !failure::lost(tx, instance.worker)? {
        left.save(tx)?;
    }

    if let Some(assignment) = &departure.assignment {
        records::execute(
            tx,
            PUT_ASSIGNMENT,
            params![id, records::encode(assignment)?],
        )?;
    }

    for attempt in &departure.history {
        records::execute(
            tx,
            INSERT_ATTEMPT_HISTORY,
            params![attempt.id, id, records::encode(attempt)?],
        )?;
    }

    instance.worker = origin.worker;
    instance.attempt = origin.attempt;
    instance.previous_attempt = origin.previous_attempt;
    instance.arrived = origin.arrived;
    instance.spec = origin.spec;
    instance.desired = DesiredState::Stopped;
    instance.observed = origin.observed;
    update_instance(tx, &instance)?;
    Ok(instance)
}

// The instance has landed: the worker it left removes what it has, with the
// files of `taken`, the checkpoint that went along.
pub(crate) fn release(tx: &Connection, id: InstanceId, taken: Option<&Checkpoint>) -> Result<()> {
    let Some(origin) = origin(tx, id)? else {
        return Ok(());
    };
    let Some(mut departure) = get(tx, id, origin.worker)? else {
        return Ok(());
    };
    departure.released = true;
    // One that only slept there has no more than a copy of its checkpoint,
    // which the worker sweeps.
    if departure.instance.arrived {
        departure.removed = true;
        return departure.settle(tx);
    }

    if let Some(taken) = taken {
        let mut taken = taken.clone();
        taken.state = State::Deleting;
        departure.discarded.push(checkpoints::bare(taken));
    }
    departure.save(tx)
}

// The next command for a worker about an instance that left it.
pub(crate) fn next_command(
    tx: &Connection,
    last: u64,
    node: NodeId,
    id: InstanceId,
) -> Result<Option<Command>> {
    let Some(mut departure) = get(tx, id, node)? else {
        return Ok(None);
    };
    if departure.instance.arrived {
        return Ok(None);
    }

    let mut instance = departure.instance.clone();
    let mut work = checkpoints::worker_work(tx, id, node)?;
    if departure.released {
        instance.desired = DesiredState::Absent;
        instance.observed = ObservedState::Deleting;
        work.extend(departure.discarded.iter().cloned());
    }

    let mut attempts = departure.history.clone();
    attempts.push(Attempt {
        id: instance.attempt,
        instance: id,
        observed: departure.instance.observed.clone(),
    });
    let restore = checkpoints::restore_source(tx, id, instance.attempt)?;
    let composed = compose(
        last,
        departure.assignment.take(),
        Order {
            instance,
            attempts,
            collect: Vec::new(),
            extras: Extras {
                management: Vec::new(),
                checkpoints: work,
                restore,
                arm: None,
            },
        },
    )?;
    let Some((command, entry)) = composed else {
        return Ok(None);
    };
    departure.assignment = Some(entry);
    departure.save(tx)?;
    Ok(Some(command))
}

impl ControllerStore {
    pub fn departures(&self, node: NodeId) -> Result<Vec<InstanceId>> {
        departed(&self.connection, node)
    }

    // A worker's report about an instance that left it. Answers whether it was
    // one.
    pub(crate) fn observe_departure(
        &mut self,
        node: NodeId,
        observation: &Observation,
        now: UnixMillis,
    ) -> Result<bool> {
        let id = observation.instance.id;
        let tx = self.connection.write()?;
        let Some(mut departure) = get(&tx, id, node)? else {
            return Ok(false);
        };
        let Some(mut assigned) = departure.assignment.take() else {
            return Err(StoreError::conflict(
                "worker observation has no accepted assignment",
            ));
        };
        let digest = observation_digest(observation)?;
        if replayed(&assigned, observation, &digest)? {
            return Ok(true);
        }

        if observation.command_sequence > assigned.command {
            return Err(StoreError::conflict(
                "worker observation refers to an unknown command",
            ));
        }

        let management = management::observed_leases(
            &tx,
            node,
            id,
            observation.command_sequence,
            &observation.management,
        )?;
        management::apply_observations(&tx, &management)?;
        let (discarded, reported): (Vec<_>, Vec<_>) = observation
            .checkpoints
            .iter()
            .cloned()
            .partition(|report| departure.discarded.iter().any(|gone| gone.id == report.id));
        checkpoints::observe_worker(&tx, id, &reported, now)?;
        departure.discarded.retain(|gone| {
            !discarded
                .iter()
                .any(|report| report.id == gone.id && matches!(report.state, State::Deleted))
        });
        departure.removed |= departure.released
            && observation.instance.observed == ObservedState::Removed
            && observation
                .ownership
                .as_ref()
                .is_some_and(|proof| proof.cleanup == CleanupState::ResourcesRemoved);
        assigned.observation = Some(Observed {
            sequence: observation.sequence,
            digest,
            observation: without_log_tails(observation),
        });
        departure.assignment = Some(assigned);
        departure.settle(&tx)?;
        tx.commit()?;
        Ok(true)
    }
}

impl OfflineDatabase {
    // The instances that left a worker which still has something of them, as
    // they were then, with their attempts there.
    pub fn departures(&self) -> Result<Vec<(Instance, Vec<Attempt>)>> {
        let departures: Vec<Departure> = records::list(self.connection(), ALL, [])?;
        Ok(departures
            .into_iter()
            .filter(|departure| !departure.removed && !departure.instance.arrived)
            .map(|departure| {
                let mut attempts = departure.history;
                attempts.push(Attempt {
                    id: departure.instance.attempt,
                    instance: departure.instance.id,
                    observed: departure.instance.observed.clone(),
                });
                (departure.instance, attempts)
            })
            .collect())
    }
}
