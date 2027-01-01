use std::collections::BTreeSet;

use capsid_database::Result;
use capsid_model::{
    NodeId, RequestId, WorkloadId,
    time::UnixMillis,
    workload::{Lifecycle, MAX_OWNED_REPLICAS, MAX_SYSTEM_REPLICAS, Template, Workload},
};
use capsid_placement::{Candidate, Demand, covers};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore, drain, failure,
        projects::policy,
        workloads::{
            find, find_revision,
            scaling::{active, add_replica, retire},
            update_workload,
        },
    },
    conversion::to_u16,
};

impl ControllerStore {
    // Gives a system workload a pending replica on each worker it covers
    // among `candidates`, the online workers, and retires the replicas of
    // workers it no longer covers. A replica stays while its worker drains or
    // is out of reach, and goes once the worker is lost.
    pub fn reconcile_system(
        &mut self,
        id: WorkloadId,
        candidates: &[Candidate],
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut workload = find(&tx, id)?;
        if !workload.system || workload.state != Lifecycle::Active {
            return Ok(());
        }

        follow_workers(&tx, &mut workload, candidates, now)?;
        update_workload(&tx, &workload, now)?;
        tx.commit()
    }
}

pub(crate) fn follow_workers(
    connection: &Connection,
    workload: &mut Workload,
    candidates: &[Candidate],
    now: UnixMillis,
) -> Result<()> {
    let template = find_revision(connection, workload.revision)?.spec;
    let covered = covered(connection, workload, &template, candidates)?;
    let online: BTreeSet<NodeId> = candidates.iter().map(|candidate| candidate.node).collect();
    for replica in &mut workload.replicas {
        if !active(replica) {
            continue;
        }

        let leaves = match replica.node {
            Some(node) if covered.contains(&node) => false,
            Some(node) if failure::lost(connection, node)? => true,
            Some(node) => online.contains(&node) && drain::draining(connection, node)?.is_none(),
            None => true,
        };
        if leaves {
            retire(connection, replica, workload.update.drain_timeout_ms, now)?;
        }
    }

    for node in covered.iter().copied() {
        let held = workload
            .replicas
            .iter()
            .any(|replica| active(replica) && replica.node == Some(node));
        if held || workload.replicas.len() >= MAX_OWNED_REPLICAS {
            continue;
        }

        add_replica(connection, workload, RequestId::new(), None)?;
        if let Some(replica) = workload.replicas.last_mut() {
            replica.node = Some(node);
        }
    }

    workload.desired_replicas = to_u16(covered.len(), "system replicas")?;
    Ok(())
}

// The workers a system workload covers: those its project's policy allows,
// that are not draining or unavailable, and that pass `covers`, up to
// `MAX_SYSTEM_REPLICAS` in node order.
fn covered(
    connection: &Connection,
    workload: &Workload,
    template: &Template,
    candidates: &[Candidate],
) -> Result<BTreeSet<NodeId>> {
    let rules = &template.launch.placement;
    let demand = Demand::try_from(&template.launch)?;
    let tolerate = policy::tolerations(connection, workload.project)?.under(&rules.tolerate);
    let mut covered = BTreeSet::new();
    for candidate in policy::placement(connection, workload.project, candidates, None)? {
        if drain::draining(connection, candidate.node)?.is_none()
            && failure::unavailable(connection, candidate.node)?.is_none()
            && covers(candidate, &demand, &rules.labels, &tolerate).is_ok()
        {
            covered.insert(candidate.node);
        }
    }
    Ok(covered
        .into_iter()
        .take(usize::from(MAX_SYSTEM_REPLICAS))
        .collect())
}

#[cfg(test)]
mod tests;
