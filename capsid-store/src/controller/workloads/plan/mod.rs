use capsid_database::Result;
use capsid_model::{
    InstanceId, RequestId, Source, Valid,
    placement::Blocked,
    run::RunSource,
    time::UnixMillis,
    workload::{
        AcquisitionState, Action, Change, DeployPlan, PlannedReplica, Spec, State, UpdateStrategy,
        changed_paths,
    },
};
use capsid_placement::{Candidate, Demand};

use crate::controller::{
    ControllerStore, placement,
    projects::policy,
    workload_sources,
    workloads::{
        created,
        deploy::{admit_replicas, deploy_with_source, existing},
        revision,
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
        source: Option<RunSource>,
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
        let after = deploy_with_source(
            &tx,
            &by,
            project,
            RequestId::new(),
            spec,
            source.as_ref(),
            wall,
        )?;
        let current = revision(&tx, after.revision)?;
        let action = match &before {
            None => Action::Create,
            Some(before) if before.revision != after.revision => Action::Update,
            Some(before) if before.generation != after.generation => Action::Scale,
            Some(_) => Action::Unchanged,
        };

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
                    created(&tx, replica.run_request)?.map(|instance| instance.id)
                }
                _ => None,
            };
            replicas.push(PlannedReplica {
                ordinal: replica.ordinal,
                id: replica.id,
                change,
                instance,
                worker: None,
                blocked: None,
            });
        }

        replicas.sort_by_key(|replica| (order(replica.change), replica.ordinal));

        let resolved = match workload_sources::find(&tx, after.revision)?.state {
            AcquisitionState::Ready { resolved, .. } => Some(resolved),
            _ => None,
        };
        let image_unresolved =
            resolved.is_none() && matches!(current.spec.launch.source, Source::Image(_));
        if let Some(candidates) = candidates {
            let demand = match &resolved {
                Some(resolved) => Demand::from(&**resolved),
                None => Demand::from(&current.spec.launch),
            };
            let candidates = policy::placement(&tx, project, candidates, None)?;
            let launching = replicas
                .iter_mut()
                .filter(|replica| matches!(replica.change, Change::Launch | Change::Replace))
                .collect::<Vec<_>>();
            let replacing = launching
                .iter()
                .map(|replica| replacement_of(replica))
                .collect::<Vec<_>>();
            let placed = placement::preview(
                &tx,
                after.id,
                &demand,
                &current.mounts,
                &candidates,
                &replacing,
                after.update.strategy == UpdateStrategy::StopBeforeStart,
            )?;
            for (replica, choice) in launching.into_iter().zip(placed) {
                match choice {
                    Ok(worker) => replica.worker = Some(worker),
                    Err(refusal) => replica.blocked = Some(Blocked::from(&refusal)),
                }
            }
        }

        // Dropping the transaction rolls the deploy back; nothing replicates.
        drop(tx);
        Ok(DeployPlan {
            name: after.name.clone(),
            action,
            workload: before.as_ref().map(|workload| workload.id),
            generation: before.as_ref().map(|workload| workload.generation),
            revision: before.as_ref().map(|workload| workload.revision),
            replicas_before: before
                .as_ref()
                .map_or(0, |workload| workload.desired_replicas),
            replicas_after: after.desired_replicas,
            changes,
            strategy: after.update.strategy,
            replicas,
            image_unresolved,
        })
    }
}

// Kept replicas first, then launches, replacements, and retirements, in the
// order the scheduler takes them.
fn order(change: Change) -> u8 {
    match change {
        Change::Keep => 0,
        Change::Launch => 1,
        Change::Replace => 2,
        Change::Retire => 3,
    }
}

fn replacement_of(replica: &PlannedReplica) -> Option<InstanceId> {
    (replica.change == Change::Replace)
        .then_some(replica.instance)
        .flatten()
}

#[cfg(test)]
mod tests;
