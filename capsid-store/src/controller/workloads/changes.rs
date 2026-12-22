use capsid_model::{
    InstanceId, ProjectId, RevisionId,
    event::{Detail, Kind as EventKind, Phase},
    workload::{Replica, State, UpdatePhase, UpdateState, UpdateStatus, Workload},
};

use crate::controller::events::Evented;

impl Evented for Workload {
    const KIND: EventKind = EventKind::Workload;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.name.to_string())
    }

    fn state(&self) -> String {
        self.state.to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let Some(before) = before else {
            return Vec::new();
        };
        let mut details = update_details(before, after);
        details.extend(replica_details(before, after));
        details
    }
}

// What changed in a workload's revision, scale, update, and traffic split.
fn update_details(before: &Workload, after: &Workload) -> Vec<Detail> {
    let mut details = Vec::new();
    if before.revision != after.revision {
        details.push(Detail::Revision {
            revision: after.revision,
        });
    }

    if before.desired_replicas != after.desired_replicas {
        details.push(Detail::Replicas {
            replicas: after.desired_replicas,
        });
    }

    if let Some(status) = &after.update_status {
        let old = before.update_status.as_ref();
        // The update failed and reverted in one commit.
        if let Some(revert) = &status.reverts
            && old.is_some_and(|old| {
                old.template_generation == revert.template_generation
                    && !matches!(old.state, UpdateState::Reverting { .. })
            })
        {
            details.push(Detail::Update {
                revision: revert.revision,
                state: "reverting".to_owned(),
                reason: Some(revert.reason.clone()),
            });
        }

        if old.is_none_or(|old| {
            old.template_generation != status.template_generation || old.state != status.state
        }) {
            let reason = match &status.state {
                UpdateState::Failed { reason } | UpdateState::Reverting { reason, .. } => {
                    Some(reason.clone())
                }
                _ => None,
            };
            details.push(Detail::Update {
                revision: status.revision,
                state: status.state.kind().as_str().to_owned(),
                reason,
            });
        }
    }

    let split = |workload: &Workload| {
        workload
            .update_status
            .as_ref()
            .and_then(UpdateStatus::split)
    };
    match (split(before), split(after)) {
        (old, Some(new)) if old != Some(new) => details.push(Detail::Traffic {
            revision: new.revision,
            percent: Some(new.percent),
        }),
        (Some(old), None) => details.push(Detail::Traffic {
            revision: old.revision,
            percent: None,
        }),
        _ => {}
    }
    details
}

// What changed in a workload's replicas.
fn replica_details(before: &Workload, after: &Workload) -> Vec<Detail> {
    let mut details = Vec::new();
    for replica in &after.replicas {
        let previous = before.replicas.iter().find(|old| old.id == replica.id);
        if let Some(instance) = bound(replica)
            && previous.and_then(bound) != Some(instance)
        {
            details.push(Detail::ReplicaBound {
                replica: replica.id,
                ordinal: replica.ordinal,
                revision: replica.revision,
                instance,
            });
        }

        let phase = rollout_phase(replica);
        if let Some((revision, phase)) = phase
            && previous.and_then(rollout_phase) != Some((revision, phase))
        {
            details.push(Detail::Rollout {
                replica: replica.id,
                ordinal: replica.ordinal,
                revision,
                phase,
            });
        }

        let reason = replica.blocked.as_ref().map(|blocked| &blocked.reason);
        let previous_reason = previous
            .and_then(|old| old.blocked.as_ref())
            .map(|blocked| &blocked.reason);
        match (previous_reason, reason) {
            (previous, Some(reason)) if previous != Some(reason) => {
                details.push(Detail::ReplicaBlocked {
                    replica: replica.id,
                    ordinal: replica.ordinal,
                    reason: reason.clone(),
                });
            }
            (Some(_), None) => details.push(Detail::ReplicaUnblocked {
                replica: replica.id,
                ordinal: replica.ordinal,
            }),
            _ => {}
        }
    }

    for replica in &before.replicas {
        if !after.replicas.iter().any(|new| new.id == replica.id) {
            details.push(Detail::ReplicaRemoved {
                replica: replica.id,
                ordinal: replica.ordinal,
            });
        }
    }
    details
}

fn bound(replica: &Replica) -> Option<InstanceId> {
    match replica.state {
        State::Bound { instance } => Some(instance),
        _ => None,
    }
}

fn rollout_phase(replica: &Replica) -> Option<(RevisionId, Phase)> {
    replica
        .rollout
        .as_ref()
        .map(|rollout| (rollout.selection.revision, phase(&rollout.phase)))
}

fn phase(phase: &UpdatePhase) -> Phase {
    match phase {
        UpdatePhase::Preparing { .. } => Phase::Preparing,
        UpdatePhase::Starting { .. } => Phase::Starting,
        UpdatePhase::Switching => Phase::Switching,
        UpdatePhase::Draining { .. } => Phase::Draining,
        UpdatePhase::Retiring => Phase::Retiring,
        UpdatePhase::Aborting { .. } => Phase::Aborting,
        UpdatePhase::Succeeded => Phase::Succeeded,
        UpdatePhase::Failed { .. } => Phase::Failed,
    }
}
