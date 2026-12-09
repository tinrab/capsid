use capsid_database::Result;
use capsid_model::{
    ProjectId, RequestId, Valid,
    placement::{Blocked, Rules},
    time::UnixMillis,
    workload::{
        AcquisitionState, Action, Change, DeployPlan, Placement, PlannedReplica, Revision, Spec,
        State, UpdateStrategy, Workload, changed_paths,
    },
};
use capsid_placement::{Candidate, Demand};
use rusqlite::Connection;

use crate::controller::{
    ControllerStore,
    placement::{self, Planned},
    projects::policy,
    workload_sources,
    workloads::{
        created,
        deploy::{admit_replicas, deploy, existing},
        revision, system,
    },
};

impl ControllerStore {
    // What deploying `spec` would do. The plan runs the deploy in a
    // transaction it drops, so it checks what a deploy checks and writes
    // nothing. `candidates` are the workers a cluster workload could use;
    // a local one gets no placement.
    pub fn plan_workload(
        &mut self,
        spec: Valid<Spec>,
        candidates: Option<&[Candidate]>,
        wall: UnixMillis,
    ) -> Result<DeployPlan> {
        let project = self.project();
        let by = self.requester();
        let tx = self.connection.write()?;
        let before = existing(&tx, project, &spec.template.name)?;
        let previous = before
            .as_ref()
            .map(|workload| revision(&tx, workload.revision))
            .transpose()?;
        admit_replicas(&tx, self.home, project, &spec, before.as_ref())?;
        let changes = match &previous {
            Some(previous) => changed_paths(
                &serde_json::to_value(&previous.spec)?,
                &serde_json::to_value(&spec.template)?,
            ),
            None => Vec::new(),
        };
        let mut after = deploy(&tx, &by, project, RequestId::new(), spec, wall)?;
        if let (Some(candidates), true) = (candidates, after.system) {
            system::follow_workers(&tx, &mut after, candidates)?;
        }

        let current = revision(&tx, after.revision)?;
        let action = match &before {
            None => Action::Create,
            Some(before) if before.revision != after.revision => Action::Update,
            Some(before) if before.generation != after.generation => Action::Scale,
            Some(_) => Action::Unchanged,
        };
        let mut replicas = planned_replicas(&tx, &after)?;
        let resolved = match workload_sources::find(&tx, after.revision)?.state {
            AcquisitionState::Ready { resolved, .. } => Some(resolved),
            _ => None,
        };
        // A system replica's worker is its own; there is nothing to choose.
        if let (Some(candidates), Placement::Cluster(rules), false) =
            (candidates, &current.spec.placement, after.system)
        {
            let demand = match &resolved {
                Some(resolved) => Demand::from(&**resolved),
                None => Demand::from(&current.spec.launch),
            };
            let candidates = policy::placement(&tx, project, candidates, None)?;
            let preview = Preview {
                workload: &after,
                revision: &current,
                demand: &demand,
                rules,
                candidates: &candidates,
            };
            preview.place(&tx, project, &mut replicas)?;
        }

        let warnings = warnings(&after);
        // Dropping the transaction rolls the deploy back; nothing replicates.
        drop(tx);
        Ok(DeployPlan {
            name: after.name,
            action,
            workload: before.as_ref().map(|workload| workload.id),
            generation: before.as_ref().map(|workload| workload.generation),
            revision: before.as_ref().map(|workload| workload.revision),
            replicas_before: before
                .as_ref()
                .map_or(0, |workload| workload.desired_replicas),
            replicas_after: after.desired_replicas,
            changes,
            update: after.update.clone(),
            replicas,
            image_unresolved: resolved.is_none(),
            warnings,
            admission: Vec::new(),
        })
    }
}

fn planned_replicas(tx: &Connection, after: &Workload) -> Result<Vec<PlannedReplica>> {
    let mut replicas = Vec::with_capacity(after.replicas.len());
    for replica in &after.replicas {
        let change = match replica.state {
            State::Pending => Change::Launch,
            State::Retiring { .. } | State::Deleting { .. } => Change::Retire,
            State::Removed => continue,
            State::Bound { .. } if replica.revision != after.revision => Change::Replace,
            State::Bound { .. } | State::Failed { .. } => Change::Keep,
        };
        let instance = match replica.state {
            State::Bound { instance } => Some(instance),
            State::Retiring { .. } | State::Deleting { .. } => {
                created(tx, replica.run_request)?.map(|instance| instance.id)
            }
            _ => None,
        };
        replicas.push(PlannedReplica {
            ordinal: replica.ordinal,
            id: replica.id,
            change,
            instance,
            worker: replica.node,
            blocked: None,
            preempts: Vec::new(),
        });
    }

    replicas.sort_by_key(|replica| (replica.change, replica.ordinal));
    Ok(replicas)
}

struct Preview<'a> {
    workload: &'a Workload,
    revision: &'a Revision,
    demand: &'a Demand,
    rules: &'a Rules,
    candidates: &'a [&'a Candidate],
}

impl Preview<'_> {
    // Where each launching replica would go, or why it could not.
    fn place(
        &self,
        tx: &Connection,
        project: ProjectId,
        replicas: &mut [PlannedReplica],
    ) -> Result<()> {
        let launching = replicas
            .iter_mut()
            .filter(|replica| matches!(replica.change, Change::Launch | Change::Replace))
            .collect::<Vec<_>>();
        let replacing = launching
            .iter()
            .map(|replica| {
                replica
                    .instance
                    .filter(|_| replica.change == Change::Replace)
            })
            .collect::<Vec<_>>();
        let placed = placement::preview(
            tx,
            project,
            self.workload.id,
            self.demand,
            self.rules,
            &self.revision.mounts,
            self.candidates,
            &replacing,
            self.workload.update.strategy == UpdateStrategy::StopBeforeStart,
        )?;
        for (replica, Planned { choice, preemption }) in launching.into_iter().zip(placed) {
            match choice {
                Ok(worker) => replica.worker = Some(worker),
                Err(refusal) => replica.blocked = Some(Blocked::from(&refusal)),
            }

            if let Some(preemption) = preemption {
                replica.worker = Some(preemption.node);
                replica.preempts = preemption.victims;
            }
        }
        Ok(())
    }
}

fn warnings(after: &Workload) -> Vec<String> {
    let mut warnings = Vec::new();
    if let Some(budget) = after.disruption
        && after.desired_replicas > 0
        && budget.required(after.desired_replicas) >= after.desired_replicas
    {
        warnings.push(format!(
            "disruption budget {budget} keeps all {} replicas; drains and moves wait on it",
            after.desired_replicas
        ));
    }
    warnings
}

#[cfg(test)]
mod tests;
