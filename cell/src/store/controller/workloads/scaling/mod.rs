use std::cmp::Reverse;

use cell_model::{
    DesiredState, ObservedState, OperationKind, ReplicaId, RequestId,
    restart::Phase,
    workload::{
        DesiredSelection, FailoverPolicy, Kind, Lifecycle, MAX_REPLICAS, Placement, Replica,
        RetirementPhase, Selection, State, Template, UpdateStrategy, Workload,
    },
};
use rusqlite::{Connection, Transaction};

use super::{
    StoreError, created, manual_stop, revision,
    rollout::{begin_rollout, insert_launch},
};
use crate::{
    runs::RunState,
    store::controller::{failure, find_instance, find_intent, put_instance, save_intent},
    workload::MAX_OWNED_REPLICAS,
};

pub(crate) fn desired(workload: &Workload) -> DesiredSelection {
    DesiredSelection {
        revision: workload.revision,
        replicas: workload.desired_replicas,
        generation: workload.generation,
        template_generation: workload.template_generation,
    }
}

pub(crate) fn increment(value: u64) -> Result<u64, StoreError> {
    value
        .checked_add(1)
        .ok_or_else(|| StoreError::Conflict("workload generation exhausted".into()))
}

pub(crate) fn validate_count(count: u16, exclusive: bool) -> Result<(), StoreError> {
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

pub(crate) fn validate_template_change(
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

    if !cell_model::PublishedPort::same_bindings(
        &current.launch.published_ports,
        &next.launch.published_ports,
    ) {
        return Err(StoreError::Conflict("service host bindings cannot change during an update; remove and redeploy to select new bindings".into()));
    }

    if !workload.managed_publications() && !current.launch.published_ports.is_empty() {
        return Err(StoreError::Conflict(
            "job publications are owned by each run; remove and redeploy to update them".into(),
        ));
    }

    if count > 1 && next.launch.has_exclusive_storage() {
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
            let instance = find_instance(connection, instance)?;
            if instance.desired == DesiredState::Absent {
                return Err(StoreError::Conflict(
                    "serving instance is being removed".into(),
                ));
            }

            if manual_stop(connection, &instance)? {
                return Err(StoreError::Conflict(
                    "service was manually stopped; explicitly start it before updating".into(),
                ));
            }
            if (instance.spec.has_exclusive_storage() || next.launch.has_exclusive_storage())
                && next.update.strategy != UpdateStrategy::StopBeforeStart
            {
                return Err(StoreError::Conflict(
                    "exclusive volumes and workspace writers require update.strategy = 'stop_before_start'".into(),
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn retire_unavailable(
    tx: &Transaction<'_>,
    workload: &mut Workload,
) -> Result<(), StoreError> {
    let definition = revision(tx, workload.revision)?;
    let mut room = MAX_OWNED_REPLICAS.saturating_sub(workload.replicas.len());
    for replica in &mut workload.replicas {
        let State::Bound { instance } = replica.state else {
            continue;
        };
        let instance = find_instance(tx, instance)?;
        let Some(node) = instance.worker else {
            continue;
        };
        let Some(cause) = failure::unavailable(tx, node)? else {
            if replica.failure.take().is_some() {
                replica.blocked = None;
            }

            continue;
        };
        replica.failure = Some(cause);
        let blocked = if !instance.spec.mounts.is_empty() || !definition.mounts.is_empty() {
            Some("worker unavailable: local volumes remain pinned to their original node")
        } else if instance.spec.has_exclusive_storage()
            || definition.spec.launch.has_exclusive_storage()
        {
            Some(
                "worker unavailable: workspace writer requires confirmed fencing before replacement",
            )
        } else if instance.desired != DesiredState::Running || manual_stop(tx, &instance)? {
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

        retire(tx, replica, workload.update.drain_timeout_ms)?;
        replica.blocked = Some(
            "worker unavailable: replacement proceeds while old execution awaits removal proof"
                .into(),
        );
        room -= 1;
    }
    Ok(())
}

pub(crate) fn retire(
    tx: &Transaction<'_>,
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
        if let Some(mut instance) = created(tx, request)? {
            if !instance.spec.restart.is_never() {
                instance.restart.phase = Phase::Suspended;
                put_instance(tx, &instance)?;
            }
            if instance.desired != DesiredState::Absent
                && !matches!(instance.observed, ObservedState::Running { .. })
            {
                super::cleanup_request(tx, instance.id, stop, OperationKind::Stop)?;
            }
        }
        if let Some(mut intent) = find_intent(tx, request)?
            && matches!(intent.state, RunState::Pending { .. })
        {
            intent.state = RunState::Cancelled;
            save_intent(tx, &intent)?;
        }
    }
    Ok(())
}

fn active(replica: &Replica) -> bool {
    !matches!(
        replica.state,
        State::Retiring { .. } | State::Deleting { .. } | State::Removed
    )
}

fn retire_excess(tx: &Transaction<'_>, workload: &mut Workload) -> Result<(), StoreError> {
    let mut candidates = Vec::new();
    for (index, replica) in workload
        .replicas
        .iter()
        .enumerate()
        .filter(|(_, replica)| active(replica))
    {
        let healthy =
            created(tx, replica.run_request)?.is_some_and(|instance| instance.serves_traffic());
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
            tx,
            &mut workload.replicas[index],
            workload.update.drain_timeout_ms,
        )?;
    }
    Ok(())
}

fn free_ordinal(workload: &Workload) -> Result<u16, StoreError> {
    (0..=MAX_OWNED_REPLICAS as u16)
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
        .ok_or(StoreError::Busy("replica ordinal capacity is full"))
}

fn add_replica(tx: &Transaction<'_>, workload: &mut Workload) -> Result<(), StoreError> {
    let replica = Replica {
        failure: None,
        id: ReplicaId::new(),
        generation: workload.template_generation,
        ordinal: free_ordinal(workload)?,
        revision: workload.revision,
        run_request: RequestId::new(),
        state: State::Pending,
        blocked: None,
        rollout: None,
    };
    insert_launch(
        tx,
        workload.id,
        &Selection {
            revision: replica.revision,
            run_request: replica.run_request,
        },
    )?;
    workload.replicas.push(replica);
    Ok(())
}

pub(crate) fn reconcile_slots(
    tx: &Transaction<'_>,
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
            retire(tx, replica, workload.update.drain_timeout_ms)?;
        }
    }

    retire_excess(tx, workload)?;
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
        add_replica(tx, workload)?;
    }
    Ok(())
}

pub(crate) fn start_rollout(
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
            let instance = find_instance(connection, instance)?;
            if instance.desired == DesiredState::Absent || manual_stop(connection, &instance)? {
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
