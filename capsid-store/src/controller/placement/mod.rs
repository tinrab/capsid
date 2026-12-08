use capsid_database::{Result, StoreError};
use capsid_model::{
    Instance, InstanceId, InstanceSpec, NodeId, ObservedState, RequestId, VolumeMount, WorkloadId,
    placement::Refusal, volume,
};
use capsid_placement::{self as placement, Candidate, Demand, Inputs, Node, Request, Resident};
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

// The worker for a workload's replica, spread from its siblings.
pub(crate) fn select_replica<'a>(
    connection: &Connection,
    workload: WorkloadId,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
) -> Result<NodeId> {
    select_for(connection, Some(workload), spec, candidates, None)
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
    let inputs = gather(connection, &spec.mounts, candidates, restarting)?;
    let request = Request {
        demand: &Demand::from(spec),
        workload,
        restarting,
    };
    placement::score(&inputs, &request).map_err(StoreError::unplaced)
}

// Where each new replica of a workload would go, in the order the scheduler
// launches them, each counting the ones placed before it. A replica that
// replaces `Some(instance)` frees it before its launch when `stop_first`, as
// a stop-before-start update does, and after it otherwise.
pub(crate) fn preview(
    connection: &Connection,
    workload: WorkloadId,
    demand: &Demand,
    mounts: &[VolumeMount],
    candidates: &[&Candidate],
    replacing: &[Option<InstanceId>],
    stop_first: bool,
) -> Result<Vec<Result<NodeId, Refusal>>> {
    let mut inputs = gather(connection, mounts, candidates.iter().copied(), None)?;
    let request = Request {
        demand,
        workload: Some(workload),
        restarting: None,
    };
    let mut placed = Vec::with_capacity(replacing.len());
    for &old in replacing {
        if stop_first {
            retire(&mut inputs, old);
        }

        let choice = placement::score(&inputs, &request);
        if let Ok(worker) = choice {
            inputs.residents.push(Resident {
                id: None,
                worker,
                workload: Some(workload),
                demand: demand.clone(),
                dormant: false,
            });
        }

        if !stop_first {
            retire(&mut inputs, old);
        }

        placed.push(choice);
    }
    Ok(placed)
}

fn retire(inputs: &mut Inputs<'_>, instance: Option<InstanceId>) {
    if let Some(instance) = instance {
        inputs
            .residents
            .retain(|resident| resident.id != Some(instance));
    }
}

fn gather<'a>(
    connection: &Connection,
    mounts: &[VolumeMount],
    candidates: impl IntoIterator<Item = &'a Candidate>,
    restarting: Option<InstanceId>,
) -> Result<Inputs<'a>> {
    let storage_node = storage_node(connection, mounts)?;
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
    let instances = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .map(|record| Ok(serde_json::from_str::<Instance>(&record?)?))
        .collect::<Result<Vec<_>>>()?;
    let mut residents = Vec::new();
    for instance in instances {
        let Some(worker) = instance
            .worker
            .filter(|worker| nodes.iter().any(|node| node.candidate.node == *worker))
        else {
            continue;
        };
        if instance.observed == ObservedState::Removed {
            continue;
        }

        let dormant =
            Some(instance.id) != restarting && job_groups::dormant(connection, &instance)?;
        residents.push(Resident {
            id: Some(instance.id),
            worker,
            workload: instance.publisher,
            demand: Demand::from(&instance.spec),
            dormant,
        });
    }
    Ok(Inputs {
        storage_node,
        nodes,
        residents,
    })
}

fn storage_node(connection: &Connection, mounts: &[VolumeMount]) -> Result<Option<NodeId>> {
    let mut storage_node = None;
    for mount in mounts {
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
