use std::collections::BTreeSet;

use capsid_database::Result;
use capsid_model::{
    NodeId, RequestId, WorkloadId,
    time::UnixMillis,
    workload::{Lifecycle, MAX_OWNED_REPLICAS, MAX_SYSTEM_REPLICAS, Placement, Template, Workload},
};
use capsid_placement::{Candidate, Demand, covers};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore, drain, failure,
        projects::policy,
        workloads::{
            find, revision,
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
        wall: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut workload = find(&tx, id)?;
        if !workload.system || workload.state != Lifecycle::Active {
            return Ok(());
        }

        follow_workers(&tx, &mut workload, candidates)?;
        update_workload(&tx, &workload, wall)?;
        tx.commit()?;
        Ok(())
    }
}

pub(crate) fn follow_workers(
    tx: &Connection,
    workload: &mut Workload,
    candidates: &[Candidate],
) -> Result<()> {
    let template = revision(tx, workload.revision)?.spec;
    let covered = covered(tx, workload, &template, candidates)?;
    let online: BTreeSet<NodeId> = candidates.iter().map(|candidate| candidate.node).collect();
    for replica in &mut workload.replicas {
        if !active(replica) {
            continue;
        }

        let leaves = match replica.node {
            Some(node) if covered.contains(&node) => false,
            Some(node) if failure::lost(tx, node)? => true,
            Some(node) => online.contains(&node) && drain::draining(tx, node)?.is_none(),
            None => true,
        };
        if leaves {
            retire(tx, replica, workload.update.drain_timeout_ms)?;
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

        add_replica(tx, workload, RequestId::new(), None)?;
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
    tx: &Connection,
    workload: &Workload,
    template: &Template,
    candidates: &[Candidate],
) -> Result<BTreeSet<NodeId>> {
    let Placement::Cluster(rules) = &template.placement else {
        return Ok(BTreeSet::new());
    };
    let demand = Demand::from(&template.launch);
    let tolerate = policy::tolerations(tx, workload.project)?.under(&rules.tolerate);
    let mut covered = BTreeSet::new();
    for candidate in policy::placement(tx, workload.project, candidates, None)? {
        if drain::draining(tx, candidate.node)?.is_none()
            && failure::unavailable(tx, candidate.node)?.is_none()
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
