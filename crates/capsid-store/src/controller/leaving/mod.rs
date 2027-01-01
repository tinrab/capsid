use std::{cmp::Reverse, collections::BTreeSet};

use capsid_authority::{Authority, ReplicatedConnection};
use capsid_core::units::MINUTE_MS;
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, NodeId, RequestId, SleepReason,
    standby::Standby, time::UnixMillis,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, durables,
        failure::{LIST_INSTANCES_ON_WORKER, WorkerPresence},
        functions, pools, relocations, workloads,
    },
    scope::Scope,
};

const LEAVING_BY_NODE: &str = "SELECT record FROM leaving_workers WHERE node = ?1";

const LIST_LEAVING: &str = "SELECT record FROM leaving_workers ORDER BY node";

const PUT_LEAVING: &str = "
    INSERT INTO leaving_workers (node, record) VALUES (?1, ?2)
    ON CONFLICT(node) DO UPDATE SET record = excluded.record";

const DELETE_LEAVING: &str = "DELETE FROM leaving_workers WHERE node = ?1";

// How long a host may take from the end of its sandboxes until its worker is
// heard from again.
const REBOOT_MS: u64 = 10 * MINUTE_MS;

// Sleeps on one disk slow each other down.
const MAX_FALLING_ASLEEP: usize = 3;

// A worker whose host goes down, and which comes back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeavingWorker {
    pub node: NodeId,

    pub incident: RequestId,

    // From then on it counts as any worker that is away.
    pub back_by: UnixMillis,

    // Whether the leader still hears from it.
    present: bool,

    // Whether another worker was there to take its work.
    pub(crate) others: bool,

    // The sandboxes that were sent to sleep.
    asked: BTreeSet<InstanceId>,

    // The attempts that end instead.
    ending: BTreeSet<AttemptId>,
}

pub(crate) fn get(connection: &Connection, node: NodeId) -> Result<Option<LeavingWorker>> {
    records::get(connection, LEAVING_BY_NODE, [node])
}

pub(crate) fn admit(connection: &Connection, node: NodeId) -> Result<()> {
    match get(connection, node)? {
        Some(worker) => Err(StoreError::busy(format!(
            "the worker's host is going down, and should be back by {}",
            worker.back_by.timestamp()
        ))),
        None => Ok(()),
    }
}

pub(crate) fn forget(connection: &Connection, node: NodeId) -> Result<()> {
    records::execute(connection, DELETE_LEAVING, [node])?;
    Ok(())
}

// The attempts that a worker whose host goes down has to stop, once the leader
// knows of it.
pub fn ending(authority: &Authority, node: NodeId) -> Result<Option<Vec<AttemptId>>> {
    let connection = ReplicatedConnection::open_controller(authority)?;
    Ok(get(&connection, node)?.map(|worker| worker.ending.into_iter().collect()))
}

fn put(connection: &Connection, worker: &LeavingWorker) -> Result<()> {
    records::execute(
        connection,
        PUT_LEAVING,
        params![worker.node, records::encode(worker)?],
    )?;
    Ok(())
}

impl LeavingWorker {
    fn new(node: NodeId, sleeping_ms: u64, now: UnixMillis) -> Self {
        Self {
            node,
            incident: RequestId::new(),
            back_by: now.after(sleeping_ms).after(REBOOT_MS),
            present: true,
            others: false,
            asked: BTreeSet::new(),
            ending: BTreeSet::new(),
        }
    }
}

// What becomes of a worker that said that its host goes down.
fn observed(
    current: Option<LeavingWorker>,
    worker: &WorkerPresence,
    others: bool,
    now: UnixMillis,
) -> Option<LeavingWorker> {
    let next = match (worker.online, worker.leaving_ms) {
        (true, None) => None,
        (true, Some(sleeping_ms)) => {
            Some(current.unwrap_or_else(|| LeavingWorker::new(worker.node, sleeping_ms, now)))
        }
        (false, _) => current.filter(|current| !current.back_by.reached_by(now)),
    };
    next.map(|next| LeavingWorker {
        present: worker.online,
        others,
        ..next
    })
}

// Whether what is in memory there is something that only its user can make
// again.
fn keeps_memory(connection: &Connection, instance: &Instance) -> Result<bool> {
    if pools::get_owning_member(connection, instance.id)?.is_some()
        || functions::owning_runner(connection, instance.id)?.is_some()
    {
        return Ok(false);
    }

    let Some(workload) = workloads::get_owner(connection, instance.id)? else {
        return Ok(true);
    };
    let spec = &instance.spec;
    Ok(
        workload.job.is_none()
            && (spec.sleep_after_ms.is_some() || spec.standby == Standby::Always),
    )
}

impl ControllerStore {
    pub fn list_leaving_workers(&self) -> Result<Vec<LeavingWorker>> {
        records::list(&self.connection, LIST_LEAVING, [])
    }

    // Follows the workers whose hosts go down, until they are back or stay away.
    pub fn observe_leaving(&mut self, workers: &[WorkerPresence], now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut changed = false;
        for worker in workers {
            let current = get(&tx, worker.node)?;
            let others = workers.iter().any(|other| {
                other.node != worker.node && other.online && other.leaving_ms.is_none()
            });
            let next = observed(current.clone(), worker, others, now);
            if next == current {
                continue;
            }

            changed = true;
            match next {
                Some(next) => put(&tx, &next)?,
                None => forget(&tx, worker.node)?,
            }
        }

        if changed {
            tx.commit()?;
        }
        Ok(())
    }

    // Puts to sleep what runs on hosts that go down, and has them stop the rest.
    pub fn empty_leaving(&mut self, now: UnixMillis) -> Result<()> {
        for worker in self.list_leaving_workers()? {
            if !worker.present {
                continue;
            }

            let mut next = worker.clone();
            self.empty(&mut next, now)?;
            if next != worker {
                let tx = self.connection.write()?;
                put(&tx, &next)?;
                tx.commit()?;
            }
        }
        Ok(())
    }

    fn empty(&mut self, worker: &mut LeavingWorker, now: UnixMillis) -> Result<()> {
        let connection = &self.connection;
        let instances: Vec<Instance> =
            records::list(connection, LIST_INSTANCES_ON_WORKER, [worker.node])?;
        let mut falling_asleep = 0;
        let mut sleepers = Vec::new();
        for instance in instances {
            if instance.observed.ended() || worker.ending.contains(&instance.attempt) {
                continue;
            }

            if instance.sleep.is_some() {
                falling_asleep += usize::from(instance.asleep());
                continue;
            }

            // What moves away or stops needs nothing more, and a durable sandbox
            // ends as its class has it.
            if instance.desired != DesiredState::Running
                || relocations::moving(connection, instance.id)?.is_some()
                || durables::holds(connection, &instance)?
            {
                continue;
            }

            if worker.asked.contains(&instance.id) || !keeps_memory(connection, &instance)? {
                worker.ending.insert(instance.attempt);
            } else {
                sleepers.push(instance);
            }
        }

        sleepers.sort_by_key(|instance| {
            (
                Reverse(instance.spec.priority),
                instance.spec.resources.memory_mib,
            )
        });
        for instance in sleepers
            .into_iter()
            .take(MAX_FALLING_ASLEEP.saturating_sub(falling_asleep))
        {
            let slept = self.in_scope(Scope::Project(instance.project), |store| {
                store.sleep_instance(instance.id, RequestId::internal(), SleepReason::Reboot, now)
            });
            match slept {
                Ok(_) => {
                    worker.asked.insert(instance.id);
                }
                Err(error) if error.is_infrastructure() => return Err(error),
                // It waits for something else to end first.
                Err(error) if error.is_busy() => {}
                Err(_) => {
                    worker.ending.insert(instance.attempt);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
