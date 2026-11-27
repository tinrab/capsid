use cell_model::{WorkloadId, publication::PublicationTarget};
use rusqlite::params;

use super::{ControllerStore, StoreError, records};
use crate::{publication::wire::Route, versions};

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
            version: versions::STATE_RECORD,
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
