use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, NodeId, ObservedState, WorkloadId,
    publication::{PublicationTarget, Route, Split},
    versions,
};
use rusqlite::params;

use crate::controller::ControllerStore;

const PUT_PUBLICATION_ROUTE: &str = "
    INSERT INTO publication_routes (workload, record) VALUES (?1, ?2)
    ON CONFLICT(workload) DO UPDATE SET record = excluded.record";

const PUBLICATION_ROUTE_BY_WORKLOAD: &str =
    "SELECT record FROM publication_routes WHERE workload = ?1";

impl ControllerStore {
    pub fn get_publication_route(&self, workload: WorkloadId) -> Result<Option<Route>> {
        records::get(&self.connection, PUBLICATION_ROUTE_BY_WORKLOAD, [workload])
    }

    // The instances on `node` that a service's route may name, by their service.
    pub fn list_published_instances(&self, node: NodeId) -> Result<Vec<(WorkloadId, Instance)>> {
        let mut published: Vec<_> = self
            .list_all_instances()?
            .into_iter()
            .filter(|instance| {
                instance.worker == node
                    && instance.desired == DesiredState::Running
                    && !instance.observed.ended()
                    && instance.observed != ObservedState::Removed
            })
            .filter_map(|instance| Some((instance.publisher?, instance)))
            .collect();
        published.sort_by_key(|(_, instance)| instance.id);
        Ok(published)
    }

    pub fn publish_route(
        &mut self,
        workload: WorkloadId,
        mut targets: Vec<PublicationTarget>,
        split: Option<Split>,
    ) -> Result<Route> {
        targets.sort_by_key(|target| (target.instance, target.attempt, target.revision));
        let tx = self.connection.write()?;
        let old: Option<Route> = records::get(&tx, PUBLICATION_ROUTE_BY_WORKLOAD, [workload])?;
        if let Some(old) = old
            .as_ref()
            .filter(|old| old.targets == targets && old.split == split)
        {
            return Ok(old.clone());
        }

        let generation = old
            .map_or(Some(0), |old| old.generation.checked_add(1))
            .ok_or_else(|| StoreError::conflict("publisher route generation exhausted"))?;
        let route = Route {
            version: versions::STATE_RECORD,
            generation,
            targets,
            split,
        };
        if !route.valid() {
            return Err(StoreError::invalid("invalid publisher route set"));
        }

        records::execute(
            &tx,
            PUT_PUBLICATION_ROUTE,
            params![workload, records::encode(&route)?],
        )?;
        tx.commit()?;
        Ok(route)
    }
}

#[cfg(test)]
mod tests;
