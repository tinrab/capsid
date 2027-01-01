use std::collections::BTreeMap;

use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, InstanceId, LedgerId, NodeId, ObservedState, RequestId, StartupStage,
    failure::{self, ForgetPreview, Loss, LostLedger, LostVolume, LostWorker, Phase, WORKER_LOST},
    time::UnixMillis,
    volume::{self, Volume, backup},
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore, buckets,
    dispatch::departures,
    durables, instances, leaving, ledgers, metering,
    reach::{self, Remains},
    relocations, saves,
    volumes::{fail_backup, update_volume},
};

const LOST_WORKER_BY_NODE: &str = "SELECT record FROM lost_workers WHERE node = ?1";

pub(crate) const LIST_INSTANCES_ON_WORKER: &str = "
    SELECT record FROM instances WHERE node = ?1 AND state <> 'removed' ORDER BY rowid";

pub(crate) const LIST_VOLUMES_ON_WORKER: &str =
    "SELECT record FROM volumes WHERE node = ?1 AND state <> 'removed' ORDER BY rowid";

const LIST_PENDING_BACKUPS_ON_WORKER: &str = "
    SELECT record FROM volume_backups
    WHERE state = 'creating' AND json_extract(record, '$.worker') = ?1";

const PUT_LOSS: &str = "
    INSERT INTO worker_losses (node, record) VALUES (?1, ?2)
    ON CONFLICT(node) DO UPDATE SET record = excluded.record";

const WORKER_LOSS_BY_NODE: &str = "SELECT record FROM worker_losses WHERE node = ?1";

const LOST_WORKER_EXISTS_BY_NODE: &str =
    "SELECT EXISTS(SELECT 1 FROM lost_workers WHERE node = ?1)";

const LIST_LOST_WORKERS: &str = "SELECT record FROM lost_workers ORDER BY node";

const INSERT_LOST_WORKER: &str = "INSERT INTO lost_workers (node, record) VALUES (?1, ?2)";

const DELETE_WORKER_LOSS_BY_NODE: &str = "DELETE FROM worker_losses WHERE node = ?1";

const LIST_DELETING_VOLUMES_ON_WORKER: &str =
    "SELECT record FROM volumes WHERE node = ?1 AND state = 'deleting'";

const LIST_WORKER_LOSSES: &str = "
    SELECT record FROM worker_losses
    WHERE node NOT IN (SELECT node FROM lost_workers)
    ORDER BY node";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerPresence {
    pub node: NodeId,

    pub online: bool,

    pub reported: bool,

    // Its host goes down, and what runs there has this long to fall asleep.
    pub leaving_ms: Option<u64>,
}

pub(crate) fn loss(connection: &Connection, node: NodeId) -> Result<Option<Loss>> {
    records::get(connection, WORKER_LOSS_BY_NODE, [node])
}

// A worker that the loss detector found unavailable, or that the operator
// declared lost.
pub(crate) fn unavailable(
    connection: &Connection,
    node: NodeId,
) -> Result<Option<failure::Retirement>> {
    if let Some(worker) = records::get::<LostWorker>(connection, LOST_WORKER_BY_NODE, [node])? {
        return Ok(Some(failure::Retirement {
            node,
            incident: worker.request_id,
        }));
    }

    Ok(loss(connection, node)?
        .filter(|loss| loss.phase == Phase::Unavailable)
        .map(|loss| failure::Retirement {
            node,
            incident: loss.incident,
        }))
}

// Whether the leases of a worker have run out, which the operator who declares it
// lost doesn't prove.
pub(crate) fn silent(connection: &Connection, node: NodeId) -> Result<bool> {
    Ok(loss(connection, node)?.is_some_and(|loss| loss.phase == Phase::Unavailable))
}

pub(crate) fn lost(connection: &Connection, node: NodeId) -> Result<bool> {
    records::exists(connection, LOST_WORKER_EXISTS_BY_NODE, [node])
}

pub(crate) fn admit(connection: &Connection, node: NodeId) -> Result<()> {
    if lost(connection, node)? {
        return Err(StoreError::conflict(
            "the worker was declared lost and takes no work",
        ));
    }

    if unavailable(connection, node)?.is_some() {
        return Err(StoreError::busy(
            "worker is unavailable; wait for its fresh online report before assigning work",
        ));
    }
    Ok(())
}

impl ControllerStore {
    pub fn worker_lost(&self, node: NodeId) -> Result<bool> {
        lost(&self.connection, node)
    }

    // Whether the worker of an instance is lost or has been away for too long.
    pub fn worker_gone(&self, id: InstanceId) -> Result<bool> {
        let instance = instances::find(&self.connection, id)?;
        Ok(unavailable(&self.connection, instance.worker)?.is_some())
    }

    pub fn list_lost_workers(&self) -> Result<Vec<LostWorker>> {
        records::list(&self.connection, LIST_LOST_WORKERS, [])
    }

    // What `forget_worker` would lose for good.
    pub fn preview_forget(&self, node: NodeId) -> Result<ForgetPreview> {
        let tx = self.connection.snapshot()?;
        let instances: Vec<Instance> = records::list(&tx, LIST_INSTANCES_ON_WORKER, [node])?;
        let volumes: Vec<Volume> = records::list(&tx, LIST_VOLUMES_ON_WORKER, [node])?;
        let mut lost_ledgers: BTreeMap<LedgerId, LostLedger> = BTreeMap::new();
        for shard in ledgers::active_shards(&tx)? {
            let remains = reach::remains(&shard.replicas, &shard.previous, node);
            if remains == Remains::Enough {
                continue;
            }

            let ledger = lost_ledgers.entry(shard.ledger).or_insert(LostLedger {
                name: shard.name,
                lost: 0,
                weakened: 0,
            });
            if remains == Remains::Nothing {
                ledger.lost += 1;
            } else {
                ledger.weakened += 1;
            }
        }

        drop(tx);

        let mut lost_volumes = Vec::new();
        for volume in volumes {
            if volume.spare || volume.state == volume::State::Deleting {
                continue;
            }

            let backup = self.newest_backup(volume.id, |_| true)?;
            lost_volumes.push(LostVolume {
                name: volume.spec.name,
                backed_up_at: backup.and_then(|backup| backup.taken_at),
            });
        }
        Ok(ForgetPreview {
            node,
            instances: instances
                .into_iter()
                .map(|instance| instance.spec.name)
                .collect(),
            volumes: lost_volumes,
            ledgers: lost_ledgers.into_values().collect(),
            shards: durables::shards_at_risk(&self.connection, node)?,
            blobs: buckets::holders::held_alone(&self.connection, node)?,
        })
    }

    // Declares a worker gone: its executions count as terminated, its volumes
    // as lost, and its pending backups as failed. Forgetting a lost worker
    // again answers the first record.
    pub fn forget_worker(
        &mut self,
        node: NodeId,
        request: RequestId,
        now: UnixMillis,
    ) -> Result<LostWorker> {
        self.advance_standbys(now)?;
        let tx = self.connection.write()?;
        if let Some(record) = records::get::<LostWorker>(&tx, LOST_WORKER_BY_NODE, [node])? {
            return Ok(record);
        }

        let instances: Vec<Instance> = records::list(&tx, LIST_INSTANCES_ON_WORKER, [node])?;
        let volumes: Vec<Volume> = records::list(&tx, LIST_VOLUMES_ON_WORKER, [node])?;
        let record = LostWorker {
            node,
            request_id: request,
            forgotten_at: now,
            instances: instances
                .iter()
                .filter(|instance| instance.observed != ObservedState::Removed)
                .map(|instance| instance.id)
                .collect(),
            volumes: volumes.iter().map(|volume| volume.id).collect(),
        };
        records::execute(
            &tx,
            INSERT_LOST_WORKER,
            params![node, records::encode(&record)?],
        )?;
        metering::forget_worker(&tx, node)?;
        durables::forget_shard_replicas(&tx, node, now)?;
        ledgers::forget(&tx, node, now)?;
        departures::forget_worker(&tx, node)?;
        leaving::forget(&tx, node)?;
        for instance in &instances {
            if instance.asleep() {
                relocations::fail_over(&tx, instance)?;
            }
        }

        for mut volume in volumes {
            volume.state = match volume.state {
                _ if volume.spare => volume::State::Removed,
                volume::State::Deleting => volume::State::Removed,
                _ => volume::State::Lost,
            };
            volume.backup = None;
            update_volume(&tx, &volume, now)?;
        }

        let backups: Vec<backup::Backup> =
            records::list(&tx, LIST_PENDING_BACKUPS_ON_WORKER, [node])?;
        for mut pending in backups {
            fail_backup(&tx, &mut pending, WORKER_LOST, now)?;
        }

        tx.commit()?;
        self.settle_lost_workers(now)?;
        Ok(record)
    }

    // Records what a lost worker can no longer report: its executions
    // failed, the sandboxes that slept there too, its removals finished, and
    // its volumes' deletions done.
    pub fn settle_lost_workers(&mut self, now: UnixMillis) -> Result<()> {
        let lost = self.list_lost_workers()?;
        for worker in lost {
            let instances: Vec<Instance> =
                records::list(&self.connection, LIST_INSTANCES_ON_WORKER, [worker.node])?;
            for mut instance in instances {
                // One that goes on from a save finds out by itself.
                if saves::takeover::covered(&self.connection, &instance)? {
                    continue;
                }

                // So does a move, which may have a copy to go on from.
                if instance.sleep.is_some()
                    && instance.desired != DesiredState::Absent
                    && relocations::under_way(&self.connection, instance.id)?.is_none()
                {
                    instance = self.lose_sleep(instance.id, WORKER_LOST, now)?;
                }

                let observed = if instance.desired == DesiredState::Absent {
                    ObservedState::Removed
                } else if instance.observed.ended() || instance.observed == ObservedState::Removed {
                    continue;
                } else {
                    ObservedState::Failed {
                        stage: StartupStage::Application,
                        category: None,
                        reason: WORKER_LOST.into(),
                    }
                };
                if instance.observed != observed {
                    self.observe_instance(instance.id, instance.attempt, observed, now)?;
                }
            }

            let deleting: Vec<Volume> = records::list(
                &self.connection,
                LIST_DELETING_VOLUMES_ON_WORKER,
                [worker.node],
            )?;
            if deleting.is_empty() {
                continue;
            }

            let tx = self.connection.write()?;
            for mut volume in deleting {
                volume.state = volume::State::Removed;
                update_volume(&tx, &volume, now)?;
            }

            tx.commit()?;
        }
        Ok(())
    }

    pub fn list_worker_losses(&self) -> Result<Vec<Loss>> {
        records::list(&self.connection, LIST_WORKER_LOSSES, [])
    }

    pub fn worker_unavailable(&self, node: NodeId) -> Result<Option<failure::Retirement>> {
        unavailable(&self.connection, node)
    }

    pub fn observe_worker_availability(
        &mut self,
        epoch: u64,
        boot_ms: u64,
        workers: &[WorkerPresence],
    ) -> Result<()> {
        // No lease of a lost worker is renewed, whether it is still heard of or
        // not.
        let lost: Vec<_> = self
            .list_lost_workers()?
            .into_iter()
            .map(|worker| WorkerPresence {
                node: worker.node,
                online: false,
                reported: true,
                leaving_ms: None,
            })
            .collect();
        let others = workers
            .iter()
            .filter(|worker| lost.iter().all(|lost| lost.node != worker.node));
        let tx = self.connection.write()?;
        let mut changed = false;
        for worker in lost.iter().chain(others) {
            let current = loss(&tx, worker.node)?;
            if worker.online {
                if current.is_some() {
                    records::execute(&tx, DELETE_WORKER_LOSS_BY_NODE, [worker.node])?;
                    changed = true;
                }

                continue;
            }

            if !worker.reported || leaving::get(&tx, worker.node)?.is_some() {
                continue;
            }

            let mut next = match &current {
                Some(value)
                    if value.phase == Phase::Unavailable || value.controller_epoch == epoch =>
                {
                    value.clone()
                }
                _ => Loss {
                    node: worker.node,
                    incident: RequestId::new(),
                    controller_epoch: epoch,
                    deadline_boot_ms: boot_ms.saturating_add(failure::GRACE_MS),
                    phase: Phase::Suspected,
                },
            };
            if next.phase == Phase::Suspected && next.deadline_boot_ms <= boot_ms {
                next.phase = Phase::Unavailable;
            }
            if current.as_ref() != Some(&next) {
                records::execute(&tx, PUT_LOSS, params![worker.node, records::encode(&next)?])?;
                changed = true;
            }
        }

        if changed {
            tx.commit()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
