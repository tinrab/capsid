//! Desired configuration and uniform replica incarnations share one transaction.

use super::{
    StoreError, begin_rollout, created, find_intent, insert_launch, manual_stop, revision,
    save_intent,
};
use crate::{
    domain::{ReplicaId, RequestId, RunState},
    restart::Phase,
    workload::{
        DesiredSelection, FailoverPolicy, Kind, Lifecycle, MAX_OWNED_REPLICAS, MAX_REPLICAS,
        Placement, Replica, RetirementPhase, Selection, State, Template, UpdateStrategy, Workload,
    },
};
use rusqlite::{Connection, Transaction, params};
use std::cmp::Reverse;

pub(super) fn desired(workload: &Workload) -> DesiredSelection {
    DesiredSelection {
        revision: workload.revision,
        replicas: workload.desired_replicas,
        generation: workload.generation,
        template_generation: workload.template_generation,
    }
}

pub(super) fn increment(value: u64) -> Result<u64, StoreError> {
    value
        .checked_add(1)
        .ok_or_else(|| StoreError::Conflict("workload generation exhausted".into()))
}

pub(super) fn validate_count(count: u16, exclusive: bool) -> Result<(), StoreError> {
    if count > MAX_REPLICAS {
        return Err(StoreError::Conflict(
            "service replicas must be 0..16".into(),
        ));
    }
    if count > 1 && exclusive {
        return Err(StoreError::Conflict(
            "exclusive volumes and workspace writers permit at most one replica".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_template_change(
    connection: &Connection,
    workload: &Workload,
    current: &Template,
    next: &Template,
    count: u16,
) -> Result<(), StoreError> {
    if workload.state != Lifecycle::Active
        || workload.job.is_some()
        || next.kind != Kind::Service
        || current.kind != next.kind
    {
        return Err(StoreError::Conflict("finite job definitions are immutable; retry the pinned job or deploy a new declaration".into()));
    }
    if current.http != next.http {
        return Err(StoreError::Conflict(
            "HTTP publication mode and limits are immutable; remove and redeploy to change them"
                .into(),
        ));
    }
    if !crate::workload::same_bindings(&current.publish, &next.publish) {
        return Err(StoreError::Conflict("service host bindings cannot change during an update; remove and redeploy to select new bindings".into()));
    }
    if !workload.managed_publications() && !current.publish.is_empty() {
        return Err(StoreError::Conflict(
            "job publications are owned by each run; remove and redeploy to update them".into(),
        ));
    }
    if count > 1 && next.has_exclusive_storage() {
        return Err(StoreError::Conflict(
            "exclusive volumes and workspace writers permit at most one replica".into(),
        ));
    }
    if workload.replicas.iter().any(|replica| {
        replica
            .rollout
            .as_ref()
            .is_some_and(|rollout| !rollout.phase.terminal())
    }) {
        return Err(StoreError::Conflict(
            "another service rollout is in progress".into(),
        ));
    }
    for replica in &workload.replicas {
        if let State::Bound { instance } = replica.state {
            let instance = super::super::find_instance(connection, instance)?;
            if instance.desired == crate::domain::DesiredState::Absent {
                return Err(StoreError::Conflict(
                    "serving instance is being removed".into(),
                ));
            }
            if manual_stop(connection, &instance)? {
                return Err(StoreError::Conflict(
                    "service was manually stopped; explicitly start it before updating".into(),
                ));
            }
            if (instance.spec.has_exclusive_storage() || next.has_exclusive_storage())
                && next.update.strategy != UpdateStrategy::StopBeforeStart
            {
                return Err(StoreError::Conflict(
                    "exclusive volumes and workspace writers require update.strategy = 'stop-before-start'".into(),
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn retire_unavailable(
    connection: &Transaction<'_>,
    workload: &mut Workload,
) -> Result<(), StoreError> {
    let definition = revision(connection, workload.revision)?;
    let mut room = MAX_OWNED_REPLICAS.saturating_sub(workload.replicas.len());
    for replica in &mut workload.replicas {
        let State::Bound { instance } = replica.state else {
            continue;
        };
        let instance = super::super::find_instance(connection, instance)?;
        let Some(node) = instance.worker else {
            continue;
        };
        let Some(cause) = super::super::failure::unavailable(connection, node)? else {
            if replica.failure.take().is_some() {
                replica.blocked = None;
            }
            continue;
        };
        replica.failure = Some(cause);
        let blocked = if !instance.spec.mounts.is_empty() || !definition.mounts.is_empty() {
            Some("worker unavailable: local volumes remain pinned to their original node")
        } else if instance.spec.has_exclusive_storage() || definition.spec.has_exclusive_storage() {
            Some(
                "worker unavailable: workspace writer requires confirmed fencing before replacement",
            )
        } else if instance.desired != crate::domain::DesiredState::Running
            || manual_stop(connection, &instance)?
        {
            Some("worker unavailable: manually stopped or retained execution is not replaced")
        } else if !matches!(definition.spec.placement, Placement::Cluster { .. }) {
            Some("worker unavailable: explicit placement requires operator action")
        } else if replica.revision != workload.revision
            || replica.generation != workload.template_generation
        {
            Some("worker unavailable: resolve the pending template change before replacement")
        } else if replica
            .rollout
            .as_ref()
            .is_some_and(|r| !r.phase.terminal())
        {
            Some("worker unavailable: existing rollout retains replacement and cleanup ownership")
        } else if workload.failover == FailoverPolicy::Retain {
            Some("worker unavailable: retaining the original execution until it reconnects")
        } else if room == 0 {
            Some("worker unavailable: retained replica cleanup has reached the ownership bound")
        } else {
            None
        };
        if let Some(reason) = blocked {
            replica.blocked = Some(reason.into());
            continue;
        }
        retire(connection, replica, workload.update.drain_timeout_ms)?;
        replica.blocked = Some(
            "worker unavailable: replacement proceeds while old execution awaits removal proof"
                .into(),
        );
        room -= 1;
    }
    Ok(())
}

pub(super) fn retire(
    connection: &Transaction<'_>,
    replica: &mut Replica,
    drain_timeout_ms: u64,
) -> Result<(), StoreError> {
    replica.state = State::Retiring {
        stop: RequestId::new(),
        remove: RequestId::new(),
        drain_timeout_ms,
        phase: RetirementPhase::Withdrawing,
    };
    for (request, stop, _) in replica.retirement_launches() {
        if let Some(mut instance) = created(connection, request)? {
            if !instance.spec.restart.is_never() {
                instance.restart.phase = Phase::Suspended;
                connection.execute(
                    "UPDATE instances SET record=?1 WHERE id=?2",
                    params![serde_json::to_string(&instance)?, instance.id.to_string()],
                )?;
            }
            if instance.desired != crate::domain::DesiredState::Absent
                && !matches!(
                    instance.observed,
                    crate::domain::ObservedState::Running { .. }
                )
            {
                super::cleanup_request(
                    connection,
                    instance.id,
                    stop,
                    crate::domain::OperationKind::Stop,
                )?;
            }
        }
        if let Some(mut intent) = find_intent(connection, request)?
            && matches!(intent.state, RunState::Pending { .. })
        {
            intent.state = RunState::Cancelled;
            save_intent(connection, &intent)?;
        }
    }
    Ok(())
}

pub(super) fn reconcile_slots(
    connection: &Transaction<'_>,
    workload: &mut Workload,
) -> Result<(), StoreError> {
    if workload.job.is_none() {
        workload
            .replicas
            .retain(|replica| replica.state != State::Removed);
    }
    for replica in &mut workload.replicas {
        if matches!(replica.state, State::Pending | State::Failed { .. })
            && replica.generation != workload.template_generation
        {
            retire(connection, replica, workload.update.drain_timeout_ms)?;
        }
    }
    let active = |replica: &Replica| {
        !matches!(
            replica.state,
            State::Retiring { .. } | State::Deleting { .. } | State::Removed
        )
    };
    let mut candidates = Vec::new();
    for (index, replica) in workload
        .replicas
        .iter()
        .enumerate()
        .filter(|(_, replica)| active(replica))
    {
        let healthy = created(connection, replica.run_request)?.is_some_and(|instance| {
            instance.desired == crate::domain::DesiredState::Running
                && matches!(
                    instance.observed,
                    crate::domain::ObservedState::Running {
                        application_ready: true,
                        ..
                    }
                )
                || instance.desired == crate::domain::DesiredState::Running
                    && instance.spec.process.readiness.is_none()
                    && matches!(
                        instance.observed,
                        crate::domain::ObservedState::Running { .. }
                    )
        });
        let stable = replica
            .rollout
            .as_ref()
            .is_none_or(|rollout| rollout.phase.terminal());
        candidates.push((healthy, stable, Reverse(replica.ordinal), index));
    }
    candidates.sort();
    let excess = candidates
        .len()
        .saturating_sub(usize::from(workload.desired_replicas));
    for (_, _, _, index) in candidates.into_iter().take(excess) {
        retire(
            connection,
            &mut workload.replicas[index],
            workload.update.drain_timeout_ms,
        )?;
    }
    let count = workload
        .replicas
        .iter()
        .filter(|replica| active(replica))
        .count();
    let add = usize::from(workload.desired_replicas).saturating_sub(count);
    if workload.replicas.len() + add > MAX_OWNED_REPLICAS {
        return Err(StoreError::Busy(
            "waiting for replica cleanup before admitting more incarnations",
        ));
    }
    for _ in 0..add {
        let ordinal = (0..=MAX_OWNED_REPLICAS as u16)
            .find(|ordinal| {
                // A replacement takes over the ordinal of a retiring replica,
                // so the application sees a stable identity such as `db-0`.
                workload
                    .replicas
                    .iter()
                    .filter(|replica| {
                        !matches!(
                            replica.state,
                            State::Retiring { .. } | State::Deleting { .. }
                        )
                    })
                    .all(|replica| replica.ordinal != *ordinal)
            })
            .ok_or(StoreError::Busy("replica ordinal capacity is full"))?;
        let replica = Replica {
            failure: None,
            id: ReplicaId::new(),
            generation: workload.template_generation,
            ordinal,
            revision: workload.revision,
            run_request: RequestId::new(),
            state: State::Pending,
            blocked: None,
            rollout: None,
        };
        insert_launch(
            connection,
            workload.id,
            &Selection {
                revision: replica.revision,
                run_request: replica.run_request,
            },
        )?;
        workload.replicas.push(replica);
    }
    Ok(())
}

pub(super) fn start_rollout(
    connection: &Connection,
    workload: &mut Workload,
) -> Result<(), StoreError> {
    if workload.job.is_some()
        || workload.state != Lifecycle::Active
        || workload.replicas.iter().any(|replica| {
            matches!(
                replica.state,
                State::Retiring { .. } | State::Deleting { .. }
            ) || replica
                .rollout
                .as_ref()
                .is_some_and(|rollout| !rollout.phase.terminal())
        })
    {
        return Ok(());
    }
    let mut eligible = None;
    for replica in &workload.replicas {
        if replica.generation == workload.template_generation
            || replica
                .rollout
                .as_ref()
                .is_some_and(|rollout| rollout.generation == workload.template_generation)
        {
            continue;
        }
        if let State::Bound { instance } = replica.state {
            let instance = super::super::find_instance(connection, instance)?;
            if instance.desired == crate::domain::DesiredState::Absent
                || manual_stop(connection, &instance)?
            {
                continue;
            }
            eligible = Some(replica.id);
            break;
        }
    }
    if let Some(replica) = eligible {
        begin_rollout(
            connection,
            workload,
            replica,
            Selection {
                revision: workload.revision,
                run_request: RequestId::new(),
            },
            workload.update.clone(),
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
