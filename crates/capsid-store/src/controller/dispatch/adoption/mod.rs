use std::collections::{BTreeMap, BTreeSet};

use capsid_authority::Changed;
use capsid_database::{Result, records};
use capsid_model::{
    Attempt, AttemptId, DesiredState, Instance, InstanceId, NodeId, ObservedState, StartupStage,
    execution::{Held, Inventory, Receipt},
    failure::{MISSING_AFTER_RESTORE, UNKNOWN_AFTER_RESTORE},
    time::UnixMillis,
    volume::{self, Volume},
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore,
    dispatch::{
        Assignment, Channel, DELETE_ATTEMPT_HISTORY_BY_INSTANCE,
        DELETE_EXECUTION_ASSIGNMENT_BY_INSTANCE, LIST_ATTEMPT_HISTORY, assignment, channel,
        departures, put_assignment, put_channel,
    },
    failure::{LIST_INSTANCES_ON_WORKER, LIST_VOLUMES_ON_WORKER},
    instances::{INSERT_ATTEMPT_HISTORY, update_instance},
    ledgers, metering, sleep,
    volumes::{backups, update_volume},
};

// A worker outlives the controllers that a restore or a rebuild replaces, and may
// have gone on since the state they start from. Until the leader has taken in what
// a worker has, it sends it nothing: a command that contradicts the worker's
// journal is refused, and holds up all that follow.
impl ControllerStore {
    // The instances to ask a worker about along with its inventory, or `None` once
    // the leader has taken that in. They are those that this state never sent, but
    // that the worker may have been given and removed since.
    pub fn worker_unadopted(
        &self,
        node: NodeId,
        received: Option<&Receipt>,
    ) -> Result<Option<Vec<InstanceId>>> {
        let current = match channel(&self.connection, node)? {
            Some(channel) if !channel.adopt => return Ok(None),
            None if received.is_none() && !ledgers::recovering(&self.connection)? => {
                return Ok(None);
            }
            current => current.unwrap_or_default(),
        };
        let mut created = Vec::new();
        for instance in
            records::list::<Instance>(&self.connection, LIST_INSTANCES_ON_WORKER, [node])?
        {
            if unsent(&self.connection, &current, &instance)? {
                created.push(instance.id);
            }
        }
        Ok(Some(created))
    }

    // Takes in what a worker has, and goes on after the last command it accepted.
    pub fn adopt_worker(
        &mut self,
        node: NodeId,
        received: Option<&Receipt>,
        inventory: &Inventory,
        now: UnixMillis,
    ) -> Result<()> {
        let commits = self.connection.commits();
        let mut current = channel(&self.connection, node)?.unwrap_or_default();
        let mut held: BTreeMap<InstanceId, &Held> = inventory
            .instances
            .iter()
            .map(|held| (held.instance, held))
            .collect();
        let removed: BTreeSet<InstanceId> = inventory.removed.iter().copied().collect();
        let instances: Vec<Instance> =
            records::list(&self.connection, LIST_INSTANCES_ON_WORKER, [node])?;
        let mut uncreated = Vec::new();
        for instance in instances {
            if let Some(held) = held.remove(&instance.id) {
                self.take_in(instance, held, now)?;
            } else if instance.arrived
                || !removed.contains(&instance.id) && unsent(&self.connection, &current, &instance)?
            {
                uncreated.push(instance.id);
            } else {
                self.lose_instance(instance, now)?;
            }
        }

        let tx = self.connection.write()?;
        // The next command of these creates them.
        for id in uncreated {
            records::execute(&tx, DELETE_EXECUTION_ASSIGNMENT_BY_INSTANCE, [id])?;
        }

        departures::take_in(&tx, node, &mut held)?;
        settle_volumes(&tx, node, &inventory.volumes, now)?;
        ledgers::confirm(&tx, node, &inventory.ledger_shards, now)?;
        renumber(&tx, node, received)?;
        current.accepted = received.cloned();
        current.pending.clear();
        current.adopt = false;
        current.restored = true;
        current.strays = held
            .values()
            .filter(|held| held.desired == DesiredState::Running)
            .map(|held| held.instance)
            .collect();
        put_channel(&tx, node, &current)?;
        tx.commit()?;
        commits.return_work(node, Changed::All);
        Ok(())
    }

    // The worker went on with an instance: its newest attempt counts.
    fn take_in(&mut self, mut instance: Instance, held: &Held, now: UnixMillis) -> Result<()> {
        let id = instance.id;
        let known: Vec<Attempt> = records::list(&self.connection, LIST_ATTEMPT_HISTORY, [id])?;
        let attempts: BTreeSet<AttemptId> = known
            .iter()
            .map(|attempt| attempt.id)
            .chain([instance.attempt])
            .collect();
        let same_mounts = instance.spec.volumes().eq(held.mounts.iter().copied());
        if instance.attempt == held.attempt
            && instance.previous_attempt == held.previous_attempt
            && instance.startup_workspaces == held.startup_workspaces
            && attempts == held.attempts
            && same_mounts
        {
            return Ok(());
        }

        let tx = self.connection.write()?;
        replace_history(&tx, held, &known)?;
        if let Some(entry) = assignment(&tx, id)? {
            put_assignment(
                &tx,
                id,
                &Assignment {
                    collection: None,
                    observation: None,
                    ..entry
                },
            )?;
        }

        if instance.attempt != held.attempt {
            sleep::forget(&tx, &mut instance, now)?;
            instance.attempt = held.attempt;
            if instance.desired != DesiredState::Absent {
                instance.desired = held.desired;
            }

            // The worker reports the rest with the next command.
            instance.observed = ObservedState::Pending {
                stage: StartupStage::Admission,
                reason: None,
            };
        }

        instance.arrived = false;
        instance.previous_attempt = held.previous_attempt;
        instance
            .startup_workspaces
            .clone_from(&held.startup_workspaces);
        // It runs on a volume that this state doesn't have.
        if !same_mounts && instance.desired == DesiredState::Running {
            instance.desired = DesiredState::Stopped;
        }

        update_instance(&tx, &instance, now)?;
        tx.commit()
    }

    // The worker has nothing of an instance that it was given.
    fn lose_instance(&mut self, mut instance: Instance, now: UnixMillis) -> Result<()> {
        let id = instance.id;
        if instance.desired == DesiredState::Absent {
            self.observe_instance(id, instance.attempt, ObservedState::Removed, now)?;
            return Ok(());
        }

        if instance.sleep.is_some() {
            instance = self.lose_sleep(id, MISSING_AFTER_RESTORE, now)?;
        } else if !instance.observed.ended() {
            let observed = ObservedState::Failed {
                stage: StartupStage::Application,
                category: None,
                reason: MISSING_AFTER_RESTORE.to_owned(),
            };
            self.observe_instance(id, instance.attempt, observed, now)?;
            instance = self.find_instance(id)?;
        }

        let tx = self.connection.write()?;
        records::execute(&tx, DELETE_EXECUTION_ASSIGNMENT_BY_INSTANCE, [id])?;
        records::execute(&tx, DELETE_ATTEMPT_HISTORY_BY_INSTANCE, [id])?;
        metering::forget_attempt(&tx, instance.attempt)?;
        // Nothing of it is on the worker, as after a move there.
        instance.arrived = true;
        instance.previous_attempt = None;
        update_instance(&tx, &instance, now)?;
        tx.commit()
    }
}

// Makes the attempts that the worker has the history of an instance.
fn replace_history(connection: &Connection, held: &Held, known: &[Attempt]) -> Result<()> {
    let id = held.instance;
    records::execute(connection, DELETE_ATTEMPT_HISTORY_BY_INSTANCE, [id])?;
    for past in held.attempts.iter().filter(|past| **past != held.attempt) {
        let attempt = known
            .iter()
            .find(|attempt| attempt.id == *past)
            .cloned()
            .unwrap_or_else(|| Attempt {
                id: *past,
                instance: id,
                observed: ObservedState::Unknown {
                    reason: UNKNOWN_AFTER_RESTORE.to_owned(),
                },
            });
        records::execute(
            connection,
            INSERT_ATTEMPT_HISTORY,
            params![attempt.id, id, records::encode(&attempt)?],
        )?;
    }
    Ok(())
}

// Whether the worker was never told of an instance, when the state was saved.
fn unsent(connection: &Connection, channel: &Channel, instance: &Instance) -> Result<bool> {
    let accepted = channel.accepted.as_ref().map(|accepted| accepted.sequence);
    Ok(!instance.arrived
        && instance.previous_attempt.is_none()
        && assignment(connection, instance.id)?
            .is_none_or(|assignment| Some(assignment.command) > accepted)
        && records::list::<Attempt>(connection, LIST_ATTEMPT_HISTORY, [instance.id])?.is_empty())
}

// Takes what the worker did to its volumes. It leaves alone those that the
// leader never made, and keeps their files.
fn settle_volumes(
    connection: &Connection,
    node: NodeId,
    held: &[Volume],
    now: UnixMillis,
) -> Result<()> {
    let volumes: Vec<Volume> = records::list(connection, LIST_VOLUMES_ON_WORKER, [node])?;
    for mut volume in volumes {
        let found = held
            .iter()
            .find(|held| volume::remote::same_allocation(held, &volume));
        let state = match (&volume.state, found.map(|held| &held.state)) {
            (volume::State::Deleting, None) => volume::State::Removed,
            (volume::State::Ready | volume::State::Failed { .. }, None) => volume::State::Lost,
            (
                volume::State::Creating | volume::State::Ready | volume::State::Failed { .. },
                Some(volume::State::Deleting | volume::State::Removed),
            ) => volume::State::Deleting,
            _ => continue,
        };
        volume.state = state;
        backups::abandon(connection, &mut volume, MISSING_AFTER_RESTORE, now)?;
        // A move ends in `advance_volume_moves`, which knows what depends on it.
        update_volume(connection, &volume, now)?;
    }
    Ok(())
}

// Every instance gets a new command after the last one that the worker accepted.
fn renumber(connection: &Connection, node: NodeId, received: Option<&Receipt>) -> Result<()> {
    let Some(received) = received else {
        // An empty journal begins again, and nothing of what it was sent holds.
        return Ok(());
    };
    let instances: Vec<Instance> = records::list(connection, LIST_INSTANCES_ON_WORKER, [node])?;
    for instance in instances {
        if let Some(mut entry) = assignment(connection, instance.id)? {
            entry.command = entry.command.max(received.sequence);
            entry.fingerprint.clear();
            put_assignment(connection, instance.id, &entry)?;
        }
    }
    departures::renumber(connection, node, received.sequence)
}

#[cfg(test)]
mod tests;
