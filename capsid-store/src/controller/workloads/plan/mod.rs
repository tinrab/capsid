use capsid_database::Result;
use capsid_model::{
    RequestId, Valid,
    placement::Blocked,
    time::UnixMillis,
    workload::{
        AcquisitionState, Action, Change, DeployPlan, Placement, PlannedReplica, Spec, State,
        UpdateStrategy,
    },
};
use capsid_placement::{Candidate, Demand};
use serde_json::Value;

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

// How many changed fields a plan lists; past it, the last entry says how many
// more there are.
const MAX_CHANGES: usize = 64;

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
                worker: replica.node,
                blocked: None,
                preempts: Vec::new(),
            });
        }

        replicas.sort_by_key(|replica| (replica.change, replica.ordinal));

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
                &tx,
                project,
                after.id,
                &demand,
                rules,
                &current.mounts,
                &candidates,
                &replacing,
                after.update.strategy == UpdateStrategy::StopBeforeStart,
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
        }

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
        })
    }
}

// The dotted paths at which two manifests differ: objects are compared key by
// key, and anything else as a whole.
fn changed_paths(before: &Value, after: &Value) -> Vec<String> {
    let mut paths = Vec::new();
    collect(before, after, "", &mut paths);
    if paths.len() > MAX_CHANGES {
        let more = paths.len() - (MAX_CHANGES - 1);
        paths.truncate(MAX_CHANGES - 1);
        paths.push(format!("and {more} more"));
    }
    paths
}

fn collect(before: &Value, after: &Value, prefix: &str, paths: &mut Vec<String>) {
    match (before, after) {
        (Value::Object(before), Value::Object(after)) => {
            let mut keys = before.keys().chain(after.keys()).collect::<Vec<_>>();
            keys.sort_unstable();
            keys.dedup();
            for key in keys {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                let missing = Value::Null;
                collect(
                    before.get(key).unwrap_or(&missing),
                    after.get(key).unwrap_or(&missing),
                    &path,
                    paths,
                );
            }
        }
        (before, after) if before != after => paths.push(prefix.to_owned()),
        _ => {}
    }
}

#[cfg(test)]
mod tests;
