//! Published service routes, replicated so a new leader continues their
//! generations and proxies never see a route move backwards.

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use super::{ControllerStore, StoreError};
use crate::{domain::WorkloadId, publication::wire::Route, versions, workload::PublicationTarget};

#[cfg(test)]
mod tests;

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS publication_routes(workload TEXT PRIMARY KEY,
            record TEXT NOT NULL);",
    )?;
    Ok(())
}

fn read(connection: &Connection, workload: WorkloadId) -> Result<Option<Route>, StoreError> {
    connection
        .query_row(
            "SELECT record FROM publication_routes WHERE workload=?1",
            [workload.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

impl ControllerStore {
    /// Set the workload's route to `targets`. Its generation advances only when
    /// the targets change, and continues from the last leader's.
    pub(crate) fn publish_route(
        &mut self,
        workload: WorkloadId,
        mut targets: Vec<PublicationTarget>,
    ) -> Result<Route, StoreError> {
        targets.sort_by_key(|target| (target.instance, target.attempt, target.revision));
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old = read(&tx, workload)?;
        if let Some(old) = old.as_ref().filter(|old| old.targets == targets) {
            return Ok(old.clone());
        }
        let generation = old
            .map_or(Some(0), |old| old.generation.checked_add(1))
            .ok_or(StoreError::Conflict(
                "publisher route generation exhausted".into(),
            ))?;
        let route = Route {
            version: versions::STATE,
            generation,
            targets,
        };
        if !route.valid() {
            return Err(StoreError::Conflict("invalid publisher route set".into()));
        }
        tx.execute(
            "INSERT INTO publication_routes VALUES(?1,?2)
             ON CONFLICT(workload) DO UPDATE SET record=excluded.record",
            params![workload.to_string(), serde_json::to_string(&route)?],
        )?;
        tx.commit()?;
        Ok(route)
    }
}
