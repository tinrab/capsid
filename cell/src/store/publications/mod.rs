use rusqlite::{Connection, params};

use super::{ControllerStore, StoreError, records};
use crate::{domain::WorkloadId, publication::wire::Route, versions, workload::PublicationTarget};

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS publication_routes(workload TEXT PRIMARY KEY,
            record TEXT NOT NULL);",
    )?;
    Ok(())
}

const PUT_ROUTE: &str = "
    INSERT INTO publication_routes (workload, record) VALUES (?1, ?2)
    ON CONFLICT(workload) DO UPDATE SET record = excluded.record";

impl ControllerStore {
    pub(crate) fn publish_route(
        &mut self,
        workload: WorkloadId,
        mut targets: Vec<PublicationTarget>,
    ) -> Result<Route, StoreError> {
        targets.sort_by_key(|target| (target.instance, target.attempt, target.revision));
        let tx = self.connection.write()?;
        let old: Option<Route> = records::get(
            &tx,
            "SELECT record FROM publication_routes WHERE workload = ?1",
            [workload],
        )?;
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

        tx.execute(PUT_ROUTE, params![workload, records::encode(&route)?])?;
        tx.commit()?;
        Ok(route)
    }
}

#[cfg(test)]
mod tests;
