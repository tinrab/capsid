use capsid_database::{Result, StoreError};
use capsid_model::{
    Instance, InstanceId, InstanceSpec, NodeId, ObservedState, RequestId, WorkloadId, volume,
};
use capsid_placement::{self as placement, Candidate, Inputs, Node, Request, Resident};
use rusqlite::Connection;

use crate::{
    controller::{
        drain, failure, job_groups, management,
        volumes::{self, find_volume},
        workloads,
    },
    scope::Scope,
};

// A node takes new execution or storage only while it is neither draining nor
// lost.
pub(crate) fn admit_node(connection: &Connection, node: NodeId) -> Result<()> {
    drain::admit(connection, node)?;
    failure::admit(connection, node)
}

pub(crate) fn select<'a>(
    connection: &Connection,
    request: RequestId,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
) -> Result<NodeId> {
    select_for(
        connection,
        workloads::publisher(connection, request)?,
        spec,
        candidates,
        None,
    )
}

// The worker a restart runs on: the instance's own, or, when that worker was
// declared lost, any other that has room. An instance with volumes recovers
// through a move instead, which restores them from backups.
pub(crate) fn admit_restart(
    connection: &Connection,
    instance: &Instance,
    candidates: &[Candidate],
) -> Result<NodeId> {
    let lost = match instance.worker {
        Some(node) => failure::lost(connection, node)?,
        None => false,
    };
    if lost && !instance.spec.mounts.is_empty() {
        return Err(StoreError::conflict(
            "the instance's worker was lost with its volumes; move it to restore them from backups",
        ));
    }

    let candidates = candidates
        .iter()
        .filter(|candidate| lost || Some(candidate.node) == instance.worker);
    select_for(
        connection,
        instance.publisher,
        &instance.spec,
        candidates,
        Some(instance.id),
    )
}

fn select_for<'a>(
    connection: &Connection,
    workload: Option<WorkloadId>,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
    restarting: Option<InstanceId>,
) -> Result<NodeId> {
    let inputs = gather(connection, spec, candidates, restarting)?;
    let request = Request {
        spec,
        workload,
        restarting,
    };
    placement::score(&inputs, &request).map_err(|rejected| StoreError::busy(rejected.explain()))
}

fn gather<'a>(
    connection: &Connection,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
    restarting: Option<InstanceId>,
) -> Result<Inputs<'a>> {
    let storage_node = storage_node(connection, spec)?;
    let nodes = candidates
        .into_iter()
        .map(|candidate| {
            let unavailable = failure::unavailable(connection, candidate.node)?.is_some()
                || drain::draining(connection, candidate.node)?.is_some();
            let management =
                management::reservations(connection, candidate.node, &candidate.report)?;
            let volumes = volumes::reservations(connection, candidate.node)?;
            Ok(Node {
                candidate,
                unavailable,
                reserved: management + volumes,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut statement = connection.prepare("SELECT record FROM instances")?;
    let residents = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .map(|record| Ok(serde_json::from_str::<Instance>(&record?)?))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .filter(|instance| {
            instance.observed != ObservedState::Removed
                && nodes
                    .iter()
                    .any(|node| instance.worker == Some(node.candidate.node))
        })
        .map(|instance| {
            let dormant =
                Some(instance.id) != restarting && job_groups::dormant(connection, &instance)?;
            Ok(Resident { instance, dormant })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Inputs {
        storage_node,
        nodes,
        residents,
    })
}

fn storage_node(connection: &Connection, spec: &InstanceSpec) -> Result<Option<NodeId>> {
    let mut storage_node = None;
    for mount in &spec.mounts {
        let volume = find_volume(connection, Scope::All, mount.volume)?;
        if volume.state != volume::State::Ready {
            return Err(StoreError::conflict(
                "placement requires ready volume storage",
            ));
        }

        let owner = volume.worker.ok_or_else(|| {
            StoreError::conflict("controller-local volumes cannot be placed on enrolled workers")
        })?;
        if storage_node.is_some_and(|node| node != owner) {
            return Err(StoreError::conflict(
                "all mounted local volumes must belong to the same worker",
            ));
        }

        storage_node = Some(owner);
    }
    Ok(storage_node)
}

#[cfg(test)]
mod tests;
