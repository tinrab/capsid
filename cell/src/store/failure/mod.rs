use rusqlite::{Connection, params};

use super::{ControllerStore, StoreError, records};
use crate::{
    domain::{NodeId, RequestId, restart::BootTime},
    failure::{self, Loss, Phase},
};

const PUT_LOSS: &str = "
    INSERT INTO worker_losses (node, record) VALUES (?1, ?2)
    ON CONFLICT(node) DO UPDATE SET record = excluded.record";

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS worker_losses(node TEXT PRIMARY KEY,record TEXT NOT NULL);",
    )?;
    Ok(())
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
    pub(crate) fn worker_losses(&self) -> Result<Vec<Loss>, StoreError> {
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
        nodes: &[crate::cluster::Node],
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut changed = false;
        for node in nodes
            .iter()
            .filter(|n| n.role == crate::cluster::Role::Worker)
        {
            let current = loss(&tx, node.id)?;
            if node.availability == crate::cluster::Availability::Online {
                if current.is_some() {
                    tx.execute("DELETE FROM worker_losses WHERE node = ?1", [node.id])?;
                    changed = true;
                }

                continue;
            }

            if node.report.is_none() {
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
                    node: node.id,
                    incident: RequestId::new(),
                    controller_epoch: epoch,
                    deadline: now.after(failure::GRACE_MILLIS),
                    phase: Phase::Suspected,
                },
            };
            if next.phase == Phase::Suspected && next.deadline.reached_by(now) {
                next.phase = Phase::Unavailable;
            }
            if current.as_ref() != Some(&next) {
                tx.execute(PUT_LOSS, params![node.id, records::encode(&next)?])?;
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
