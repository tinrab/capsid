use cell_model::{
    Instance, InstanceId, InstanceSpec, NodeId, ObservedState, RequestId, WorkloadId,
    volume::VolumeState,
};
use rusqlite::Connection;

use super::{drain, failure, find_volume, job_groups, management_reservations, volumes, workloads};
use crate::{
    placement::{self, Candidate, Inputs, Node, Request, Resident},
    store::StoreError,
};

pub(crate) fn select<'a>(
    connection: &Connection,
    request: RequestId,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
) -> Result<NodeId, StoreError> {
    select_for(
        connection,
        workloads::publisher(connection, request)?,
        spec,
        candidates,
        None,
    )
}

pub(crate) fn admit_restart(
    connection: &Connection,
    instance: &Instance,
    candidates: &[Candidate],
) -> Result<(), StoreError> {
    let candidates = candidates
        .iter()
        .filter(|candidate| Some(candidate.node) == instance.worker);
    select_for(
        connection,
        instance.publisher,
        &instance.spec,
        candidates,
        Some(instance.id),
    )?;
    Ok(())
}

fn select_for<'a>(
    connection: &Connection,
    workload: Option<WorkloadId>,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
    restarting: Option<InstanceId>,
) -> Result<NodeId, StoreError> {
    let inputs = gather(connection, spec, candidates, restarting)?;
    let request = Request {
        spec,
        workload,
        restarting,
    };
    placement::score(&inputs, &request).map_err(|rejected| StoreError::Busy(rejected.explain()))
}

fn gather<'a>(
    connection: &Connection,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
    restarting: Option<InstanceId>,
) -> Result<Inputs<'a>, StoreError> {
    let storage_node = storage_node(connection, spec)?;
    let nodes = candidates
        .into_iter()
        .map(|candidate| {
            let unavailable = failure::unavailable(connection, candidate.node)?.is_some()
                || drain::draining(connection, candidate.node)?.is_some();
            let management = management_reservations(connection, candidate.node, &candidate.report)?;
            let volumes = volumes::reservations(connection, candidate.node)?;
            Ok(Node {
                candidate,
                unavailable,
                reserved: management + volumes,
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    let mut statement = connection.prepare("SELECT record FROM instances")?;
    let residents = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .map(|record| Ok(serde_json::from_str::<Instance>(&record?)?))
        .collect::<Result<Vec<_>, StoreError>>()?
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
        .collect::<Result<Vec<_>, StoreError>>()?;
    Ok(Inputs {
        storage_node,
        nodes,
        residents,
    })
}

fn storage_node(
    connection: &Connection,
    spec: &InstanceSpec,
) -> Result<Option<NodeId>, StoreError> {
    let mut storage_node = None;
    for mount in &spec.mounts {
        let volume = find_volume(connection, &mount.volume.to_string())?;
        if volume.state != VolumeState::Ready {
            return Err(StoreError::Conflict(
                "placement requires ready volume storage".into(),
            ));
        }

        let owner = volume.worker.ok_or_else(|| {
            StoreError::Conflict(
                "controller-local volumes cannot be placed on enrolled workers".into(),
            )
        })?;
        if storage_node.is_some_and(|node| node != owner) {
            return Err(StoreError::Conflict(
                "all mounted local volumes must belong to the same worker".into(),
            ));
        }

        storage_node = Some(owner);
    }
    Ok(storage_node)
}

#[cfg(test)]
mod tests;
