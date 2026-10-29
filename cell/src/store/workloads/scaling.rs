//! Desired configuration and uniform replica incarnations share one transaction.

use super::{
    StoreError, begin_rollout, created, find, find_intent, insert_launch, manual_stop, revision,
    save, save_intent,
};
use crate::{
    domain::{ReplicaId, RequestId, RevisionId},
    workload::{
        DesiredSelection, Lifecycle, Replica, RetirementPhase, State, Template, UpdateStrategy,
        Workload,
    },
};
use rusqlite::{Connection, Transaction, params};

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
    if count > crate::workload::MAX_REPLICAS {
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
        || next.kind != crate::workload::Kind::Service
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
    if !workload.managed_publications && !current.publish.is_empty() {
        return Err(StoreError::Conflict(
            "legacy service publications require removal and redeployment before updates".into(),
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
    let mut room = crate::workload::MAX_OWNED_REPLICAS.saturating_sub(workload.replicas.len());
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
        } else if !matches!(
            definition.spec.placement,
            crate::workload::Placement::Cluster { .. }
        ) {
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
        } else if workload.failover == crate::workload::FailoverPolicy::Retain {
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
                instance.restart.phase = crate::restart::Phase::Suspended;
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
            && matches!(intent.state, crate::domain::RunState::Pending { .. })
        {
            intent.state = crate::domain::RunState::Cancelled;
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
        candidates.push((healthy, stable, std::cmp::Reverse(replica.ordinal), index));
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
    if workload.replicas.len() + add > crate::workload::MAX_OWNED_REPLICAS {
        return Err(StoreError::Busy(
            "waiting for replica cleanup before admitting more incarnations",
        ));
    }
    for _ in 0..add {
        let ordinal = (0..=crate::workload::MAX_OWNED_REPLICAS as u16)
            .find(|ordinal| {
                workload
                    .replicas
                    .iter()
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
            &crate::workload::Selection {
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
            crate::workload::Selection {
                revision: workload.revision,
                run_request: RequestId::new(),
            },
            workload.update.clone(),
        )?;
    }
    Ok(())
}

/// Old receipt selections remain historical and cannot reset a later count.
pub(crate) fn migrate_scaling(connection: &Connection) -> Result<(), StoreError> {
    let records = connection
        .prepare("SELECT record FROM workloads WHERE json_extract(record,'$.generation') IS NULL")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for record in records {
        let mut workload: Workload = serde_json::from_str(&record)?;
        let desired = revision(connection, workload.revision)?;
        workload.update = desired.spec.update.clone();
        for replica in &mut workload.replicas {
            replica.generation = if replica.revision == workload.revision {
                1
            } else {
                0
            };
            if let Some(rollout) = &mut replica.rollout {
                rollout.generation = 1;
                rollout.previous_generation = 0;
                if rollout.selection.revision == workload.revision {
                    workload.update = rollout.settings.clone();
                }
            }
        }
        save(connection, &workload)?;
    }
    let requests=connection.prepare("SELECT request,record FROM workload_requests WHERE json_extract(record,'$.kind') IN ('deploy','rollback') AND json_extract(record,'$.selection') IS NULL")?
        .query_map([],|row|Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?)))?.collect::<Result<Vec<_>,_>>()?;
    for (id, record) in requests {
        let mut value: serde_json::Value = serde_json::from_str(&record)?;
        let workload = find(
            connection,
            value["workload"]
                .as_str()
                .ok_or_else(|| StoreError::Conflict("legacy receipt has no workload".into()))?,
        )?;
        let revision: RevisionId = serde_json::from_value(value["revision"].clone())?;
        let launch: RequestId = serde_json::from_value(value["run_request"].clone())?;
        let current = revision == workload.revision
            && workload.replicas.iter().any(|replica| {
                replica.run_request == launch
                    || replica
                        .rollout
                        .as_ref()
                        .is_some_and(|rollout| rollout.selection.run_request == launch)
            });
        value["selection"] = serde_json::to_value(DesiredSelection {
            revision,
            replicas: 1,
            generation: if current { 1 } else { 0 },
            template_generation: if current { 1 } else { 0 },
        })?;
        connection.execute(
            "UPDATE workload_requests SET record=?1 WHERE request=?2",
            params![serde_json::to_string(&value)?, id],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        domain::{DesiredState, NamedCreation, ObservedState, OperationKind},
        store::ControllerStore,
        workload::{Spec, UpdatePhase},
    };

    type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

    fn spec(count: u16) -> Result<Spec> {
        Ok(serde_json::from_value(serde_json::json!({
            "name":"web","kind":"service","image":"mutable","egress":"none","replicas":count
        }))?)
    }

    fn bind(
        store: &mut ControllerStore,
        workload: &Workload,
        index: usize,
    ) -> Result<crate::domain::Instance> {
        let replica = &workload.replicas[index];
        let revision = store.workload_revision(replica.revision)?;
        let mut run = revision.spec.run(revision.id);
        run.name = format!("wl-{}", replica.run_request);
        let mut resolved: crate::domain::InstanceSpec =
            serde_json::from_value(serde_json::json!({
                "name":run.name,"image":"a".repeat(64),"argv":["/bin/true"],"env":{},
                "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
            }))?;
        resolved.restart = revision.spec.restart;
        let created = store
            .create_run(
                replica.run_request,
                NamedCreation {
                    run,
                    manifest: cell_image::ContentDigest::read(b"manifest".as_slice())?,
                },
                resolved,
            )?
            .instance;
        store.observe(
            created.id,
            created.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
            },
        )?;
        store.observe_replica(
            workload.id,
            replica.id,
            &replica.state,
            State::Bound {
                instance: created.id,
            },
        )?;
        Ok(store.get(&created.id.to_string())?)
    }

    #[test]
    fn count_only_changes_keep_template_and_receipts_never_reapply_historical_intent() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let deploy = RequestId::new();
        let first = store.deploy_workload(deploy, spec(1)?)?;
        let request = RequestId::new();
        let three = store.scale_workload("web", request, 3)?;
        assert_eq!(three.replicas[0], first.replicas[0]);
        assert_eq!(three.revision, first.revision);
        assert_eq!(three.template_generation, first.template_generation);
        assert_eq!(three.generation, first.generation + 1);
        assert!(
            three
                .replicas
                .iter()
                .all(|replica| replica.rollout.is_none())
        );
        assert_eq!(store.workload_revisions("web")?.len(), 1);
        let zero = store.scale_workload("web", RequestId::new(), 0)?;
        assert!(zero.replicas.iter().all(|replica| matches!(
            replica.state,
            State::Retiring {
                phase: RetirementPhase::Withdrawing,
                ..
            }
        )));
        for replica in &zero.replicas {
            assert!(!super::super::launch_allowed(
                &store.connection,
                replica.run_request
            )?);
        }
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        assert_eq!(store.scale_workload("web", request, 3)?, zero);
        assert_eq!(store.deploy_workload(deploy, spec(1)?)?, zero);
        assert_eq!(store.workload_selection(request)?, Some(desired(&three)));
        let two = store.scale_workload("web", RequestId::new(), 2)?;
        let fresh = two
            .replicas
            .iter()
            .filter(|replica| replica.state == State::Pending)
            .collect::<Vec<_>>();
        assert_eq!(fresh.len(), 2);
        assert!(fresh.iter().all(|replica| {
            zero.replicas
                .iter()
                .all(|old| old.id != replica.id && old.run_request != replica.run_request)
        }));
        Ok(())
    }

    #[test]
    fn retirement_suspends_restart_and_cancels_an_already_accepted_start_atomically() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let mut definition = spec(1)?;
        definition.restart = crate::restart::Policy::UnlessStopped;
        let first = store.deploy_workload(RequestId::new(), definition)?;
        let instance = bind(&mut store, &first, 0)?;
        store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
        store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Stopped { outcome: None },
        )?;
        store.request(instance.id, RequestId::new(), OperationKind::Start)?;
        // Pending startup can own no established application stream, but its old
        // create/start operation must not launch after scale acceptance.
        let zero = store.scale_workload("web", RequestId::new(), 0)?;
        let current = store.get(&instance.id.to_string())?;
        assert_eq!(current.desired, DesiredState::Stopped);
        assert_eq!(current.restart.phase, crate::restart::Phase::Suspended);
        assert!(matches!(
            store.request(instance.id, RequestId::new(), OperationKind::Start),
            Err(StoreError::Conflict(_))
        ));
        assert_eq!(zero.replicas[0].retirement_launches().len(), 1);
        Ok(())
    }

    #[test]
    fn scale_down_prefers_unhealthy_replicas_and_preserves_manual_suspension() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let first = store.deploy_workload(RequestId::new(), spec(3)?)?;
        let good = bind(&mut store, &first, 2)?;
        let one = store.scale_workload("web", RequestId::new(), 1)?;
        assert!(matches!(one.replicas[2].state, State::Bound { instance } if instance == good.id));
        store.request(good.id, RequestId::new(), OperationKind::Stop)?;
        store.reconcile_workload(first.id)?;
        let current = store.workload("web")?;
        assert_eq!(current.replicas.len(), 3);
        assert_eq!(
            current.replicas[2].run_request,
            first.replicas[2].run_request
        );
        assert!(store.manually_stopped(&store.get(&good.id.to_string())?)?);
        Ok(())
    }

    #[test]
    fn one_candidate_across_service_and_count_changes_do_not_retry_failed_template() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let first = store.deploy_workload(RequestId::new(), spec(3)?)?;
        for index in 0..3 {
            bind(&mut store, &first, index)?;
        }
        let mut changed = spec(3)?;
        changed.command = vec!["replacement".into()];
        let updated = store.deploy_workload(RequestId::new(), changed)?;
        assert_eq!(
            updated
                .replicas
                .iter()
                .filter(|replica| replica.rollout.is_some())
                .count(),
            1
        );
        let failed = updated.replicas[0].rollout.as_ref().ok_or("no rollout")?;
        store.advance_rollout(
            first.id,
            first.replicas[0].id,
            failed,
            UpdatePhase::Failed {
                reason: "readiness".into(),
            },
            None,
        )?;
        store.reconcile_workload(first.id)?;
        let next = store.workload("web")?;
        assert!(next.replicas[1].rollout.is_some());
        assert!(next.replicas[2].rollout.is_none());
        let scaled = store.scale_workload("web", RequestId::new(), 4)?;
        assert_eq!(scaled.template_generation, updated.template_generation);
        assert_eq!(
            scaled.replicas[0].rollout.as_ref(),
            Some(&crate::workload::Rollout {
                phase: UpdatePhase::Failed {
                    reason: "readiness".into()
                },
                ..failed.clone()
            })
        );
        assert_eq!(scaled.replicas[3].generation, updated.template_generation);
        Ok(())
    }

    #[test]
    fn jobs_and_exclusive_mounts_reject_scaling_before_receipt_or_launch_allocation() -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let mut job = spec(1)?;
        job.kind = crate::workload::Kind::Job;
        let first = store.deploy_workload(RequestId::new(), job)?;
        let request = RequestId::new();
        assert!(matches!(
            store.scale_workload("web", request, 2),
            Err(StoreError::Conflict(_))
        ));
        assert_eq!(store.workload("web")?, first);
        assert!(store.workload_selection(request)?.is_none());
        for read_only in [false, true] {
            let mounted: Spec = serde_json::from_value(serde_json::json!({
                "name":"mounted","kind":"service","image":"mutable","replicas":2,
                "mounts":[{"volume":"data","target":"/data","read_only":read_only}]
            }))?;
            assert!(store.deploy_workload(request, mounted).is_err());
        }
        assert!(store.workload_selection(request)?.is_none());
        assert_eq!(store.workloads()?.len(), 1);
        Ok(())
    }
}
