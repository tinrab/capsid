use cell_model::{
    NodeId, RequestId,
    failure::{self, Loss, Phase},
    time::BootTime,
};
use rusqlite::{Connection, params};

use super::{ControllerStore, StoreError, records};

const PUT_LOSS: &str = "
    INSERT INTO worker_losses (node, record) VALUES (?1, ?2)
    ON CONFLICT(node) DO UPDATE SET record = excluded.record";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WorkerPresence {
    pub(crate) node: NodeId,
    pub(crate) online: bool,
    pub(crate) reported: bool,
}

pub(crate) fn loss(connection: &Connection, node: NodeId) -> Result<Option<Loss>, StoreError> {
    records::get(
        connection,
        "SELECT record FROM worker_losses WHERE node = ?1",
        [node],
    )
}

pub(crate) fn unavailable(
    connection: &Connection,
    node: NodeId,
) -> Result<Option<failure::Retirement>, StoreError> {
    Ok(loss(connection, node)?
        .filter(|l| l.phase == Phase::Unavailable)
        .map(|l| failure::Retirement {
            node,
            incident: l.incident,
        }))
}

pub(crate) fn admit(connection: &Connection, node: NodeId) -> Result<(), StoreError> {
    if unavailable(connection, node)?.is_some() {
        return Err(StoreError::Busy(
            "worker is unavailable; wait for its fresh online report before assigning work",
        ));
    }
    Ok(())
}

impl ControllerStore {
    pub(crate) fn list_worker_losses(&self) -> Result<Vec<Loss>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM worker_losses ORDER BY node",
            [],
        )
    }

    pub(crate) fn worker_unavailable(
        &self,
        node: NodeId,
    ) -> Result<Option<failure::Retirement>, StoreError> {
        unavailable(&self.connection, node)
    }

    pub(crate) fn observe_worker_availability(
        &mut self,
        epoch: u64,
        now: &BootTime,
        workers: &[WorkerPresence],
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut changed = false;
        for worker in workers {
            let current = loss(&tx, worker.node)?;
            if worker.online {
                if current.is_some() {
                    tx.execute("DELETE FROM worker_losses WHERE node = ?1", [worker.node])?;
                    changed = true;
                }

                continue;
            }

            if !worker.reported {
                continue;
            }

            let mut next = match &current {
                Some(value)
                    if value.phase == Phase::Unavailable
                        || value.controller_epoch == epoch
                            && value.deadline.boot_id == now.boot_id =>
                {
                    value.clone()
                }
                _ => Loss {
                    node: worker.node,
                    incident: RequestId::new(),
                    controller_epoch: epoch,
                    deadline: now.after(failure::GRACE_MS),
                    phase: Phase::Suspected,
                },
            };
            if next.phase == Phase::Suspected && next.deadline.reached_by(now) {
                next.phase = Phase::Unavailable;
            }
            if current.as_ref() != Some(&next) {
                tx.execute(PUT_LOSS, params![worker.node, records::encode(&next)?])?;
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
