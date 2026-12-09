use std::{fs, slice};

use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, Instance, InstanceSpec, Name, NamedCreation, ObservedState, OperationKind, Valid,
    time::UnixMillis,
    workload::{FailoverPolicy, MAX_OWNED_REPLICAS, Spec, State, Workload},
};

use crate::{
    ClaimVolumes, NewInstance,
    controller::failure::*,
    testing::{self, valid_name},
};

fn worker(node: NodeId, online: bool) -> WorkerPresence {
    WorkerPresence {
        node,
        online,
        reported: true,
    }
}

fn time(boot: &str, millis: u64) -> BootTime {
    BootTime {
        boot_id: boot.into(),
        ms: millis,
    }
}

#[test]
fn test_loss_requires_continuous_grace_and_a_new_controller_or_boot_restarts_suspicion() -> Result {
    let mut store = testing::store()?;
    let id = NodeId::new();
    let offline = worker(id, false);
    store.observe_worker_availability(1, &time("a", 1000), slice::from_ref(&offline))?;
    let original = store.list_worker_losses()?.remove(0);
    store.observe_worker_availability(1, &time("a", 30_999), slice::from_ref(&offline))?;
    assert!(store.worker_unavailable(id)?.is_none());
    store.observe_worker_availability(2, &time("a", 31_000), slice::from_ref(&offline))?;
    let restarted = store.list_worker_losses()?.remove(0);
    assert_ne!(restarted.incident, original.incident);
    assert_eq!(restarted.phase, Phase::Suspected);
    store.observe_worker_availability(2, &time("b", 0), slice::from_ref(&offline))?;
    assert!(store.worker_unavailable(id)?.is_none());
    store.observe_worker_availability(2, &time("b", 30_000), slice::from_ref(&offline))?;
    let unavailable = store.worker_unavailable(id)?.ok_or("loss did not mature")?;
    store.observe_worker_availability(3, &time("c", 0), slice::from_ref(&offline))?;
    assert_eq!(store.worker_unavailable(id)?, Some(unavailable));
    store.observe_worker_availability(3, &time("c", 1), &[worker(id, true)])?;
    assert!(store.list_worker_losses()?.is_empty());
    Ok(())
}

fn bind(store: &mut ControllerStore, workload: &Workload, node: NodeId) -> Result<Vec<Instance>> {
    let revision = store.find_workload_revision(workload.revision)?;
    let mut instances = Vec::new();
    for replica in workload
        .replicas
        .iter()
        .filter(|r| r.state == State::Pending)
    {
        let mut run = revision.spec.run(revision.id);
        run.name = Name::workload_run(replica.run_request.as_uuid());
        let mut spec: InstanceSpec = serde_json::from_value(
            serde_json::json!({"name":run.name,"image":format!("sha256:{}", "a".repeat(64)),"argv":["/bin/true"],"environment":{},"resources":run.launch.resources}),
        )?;
        spec.mounts = revision.mounts.clone();
        let created = store
            .create_instance(
                NewInstance::new(replica.run_request, spec)
                    .run(NamedCreation {
                        run,
                        manifest: format!("sha256:{}", "b".repeat(64)).parse()?,
                    })
                    .on(node),
            )?
            .instance;
        store.observe_replica(
            workload.id,
            replica.id,
            &State::Pending,
            State::Bound {
                instance: created.id,
            },
            UnixMillis::now(),
        )?;
        store.observe_instance(
            created.id,
            created.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
                sidecars: Vec::new(),
            },
        )?;
        instances.push(created);
    }
    Ok(instances)
}

#[test]
fn test_repeated_losses_stop_at_the_owned_replica_bound_instead_of_forgetting_cleanup_debt()
-> Result {
    let mut store = testing::store()?;
    let spec: Spec = serde_json::from_value(
        serde_json::json!({"name":"service","kind":"service","image":"base","replicas":2,"egress":"none","failover":"replace_unreachable","placement":{"mode":"cluster"}}),
    )?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    for incident in 0..64 {
        let id = NodeId::new();
        let current = store.find_workload("service")?;
        bind(&mut store, &current, id)?;
        let offline = worker(id, false);
        let begin = incident * 60_000;
        store.observe_worker_availability(1, &time("a", begin), slice::from_ref(&offline))?;
        store.observe_worker_availability(
            1,
            &time("a", begin + 30_000),
            slice::from_ref(&offline),
        )?;
        store.reconcile_workload(workload.id, UnixMillis::now())?;
        assert!(store.find_workload("service")?.replicas.len() <= MAX_OWNED_REPLICAS);
    }
    let current = store.find_workload("service")?;
    assert_eq!(current.replicas.len(), MAX_OWNED_REPLICAS);
    assert_eq!(
        current
            .replicas
            .iter()
            .filter(|r| matches!(r.state, State::Bound { .. })
                && r.blocked
                    .as_ref()
                    .is_some_and(|s| s.reason.contains("ownership bound")))
            .count(),
        2
    );
    Ok(())
}

#[test]
fn test_replacement_restores_multiple_replica_slots_without_forgetting_old_ownership() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let id = NodeId::new();
    let spec: Spec = serde_json::from_value(
        serde_json::json!({"name":"service","kind":"service","image":"base","replicas":2,"egress":"none","failover":"replace_unreachable","placement":{"mode":"cluster"}}),
    )?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let old = bind(&mut store, &workload, id)?;
    let offline = worker(id, false);
    store.observe_worker_availability(1, &time("a", 0), slice::from_ref(&offline))?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    assert_eq!(store.find_workload("service")?.replicas.len(), 2);
    store.observe_worker_availability(1, &time("a", 30_000), slice::from_ref(&offline))?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    let replaced = store.find_workload("service")?;
    assert_eq!(replaced.replicas.len(), 4);
    assert_eq!(
        replaced
            .replicas
            .iter()
            .filter(|r| matches!(r.state, State::Pending))
            .count(),
        2
    );
    assert_eq!(
        replaced
            .replicas
            .iter()
            .filter(|r| matches!(r.state, State::Retiring { .. }) && r.failure.is_some())
            .count(),
        2
    );
    assert_eq!(replaced.generation, workload.generation);
    assert_eq!(replaced.revision, workload.revision);
    // Replacements take over the retiring replicas' ordinals, so the
    // application sees the same `service-0` and `service-1` identities.
    let ordinals = |pending: bool| {
        let mut ordinals: Vec<_> = replaced
            .replicas
            .iter()
            .filter(|r| matches!(r.state, State::Pending) == pending)
            .map(|r| r.ordinal)
            .collect();
        ordinals.sort_unstable();
        ordinals
    };
    assert_eq!(ordinals(true), vec![0, 1]);
    assert_eq!(ordinals(false), vec![0, 1]);
    let identity = replaced.replica_environment(&replaced.replicas[0]);
    assert!(identity["CAPSID_REPLICA"].starts_with("service-"));
    for instance in old {
        assert_ne!(
            store.find_instance(instance.id)?.observed,
            ObservedState::Removed
        );
    }
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    assert_eq!(store.find_workload("service")?, replaced);
    drop(store);
    fs::remove_file(&path)?;
    let store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.find_workload("service")?, replaced);
    assert!(store.worker_unavailable(id)?.is_some());
    Ok(())
}

#[test]
fn test_volumes_jobs_and_manual_stops_never_turn_into_fresh_stateless_execution() -> Result {
    let mut store = testing::store()?;
    let id = NodeId::new();
    let volume = store.create_volume_on(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        Some(id),
    )?;
    store.observe_volume(volume.id, volume::State::Ready)?;
    let mut owners = Vec::new();
    for (name, kind, mounts) in [
        (
            "stateful",
            "service",
            vec![serde_json::json!({"volume":"data","target":"/data"})],
        ),
        ("job", "job", vec![]),
        ("stopped", "service", vec![]),
    ] {
        let spec: Spec = serde_json::from_value(
            serde_json::json!({"name":name,"kind":kind,"image":"base","egress":"none","failover":if kind == "service" { "replace_unreachable" } else { "retain" },"placement":{"mode":"cluster"},"mounts":mounts}),
        )?;
        let workload =
            store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
        let instances = bind(&mut store, &workload, id)?;
        if name == "stopped" {
            store.request_operation(instances[0].id, RequestId::new(), OperationKind::Stop)?;
        }
        owners.push((workload, instances));
    }
    let offline = worker(id, false);
    store.observe_worker_availability(1, &time("a", 0), slice::from_ref(&offline))?;
    store.observe_worker_availability(1, &time("a", 30_000), slice::from_ref(&offline))?;
    for (workload, instances) in owners {
        store.reconcile_workload(workload.id, UnixMillis::now())?;
        let current = store.find_workload(workload.id)?;
        assert_eq!(current.replicas.len(), 1);
        assert!(
            matches!(current.replicas[0].state,State::Bound{instance} if instance==instances[0].id)
        );
        if workload.job.is_none() {
            assert!(current.replicas[0].blocked.is_some());
        }
    }
    assert_eq!(store.find_volume("data")?.id, volume.id);
    Ok(())
}

#[test]
fn test_default_service_retains_its_execution_through_loss_reopen_and_reconnect() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let id = NodeId::new();
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"retained", "kind":"service", "image":"base", "egress":"none",
        "placement":{"mode":"cluster"}
    }))?;
    assert_eq!(spec.failover, FailoverPolicy::Retain);
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let instances = bind(&mut store, &workload, id)?;
    let before = store.find_workload("retained")?;
    let offline = worker(id, false);
    store.observe_worker_availability(1, &time("a", 0), slice::from_ref(&offline))?;
    store.observe_worker_availability(1, &time("a", 90_000), &[offline])?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    let retained = store.find_workload("retained")?;
    assert_eq!(retained.replicas.len(), 1);
    assert_eq!(retained.replicas[0].id, before.replicas[0].id);
    assert_eq!(
        retained.replicas[0].run_request,
        before.replicas[0].run_request
    );
    assert_eq!(retained.replicas[0].state, before.replicas[0].state);
    assert!(retained.replicas[0].failure.is_some());
    assert!(
        retained.replicas[0]
            .blocked
            .as_ref()
            .is_some_and(|blocked| blocked.reason.contains("retaining"))
    );
    assert_eq!(
        store.find_instance(instances[0].id.to_string())?.desired,
        DesiredState::Running
    );
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    assert_eq!(store.find_workload("retained")?, retained);
    store.observe_worker_availability(2, &time("b", 0), &[worker(id, true)])?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    let reconnected = store.find_workload("retained")?;
    assert_eq!(reconnected.replicas[0].state, before.replicas[0].state);
    assert_eq!(
        reconnected.replicas[0].run_request,
        before.replicas[0].run_request
    );
    assert!(reconnected.replicas[0].failure.is_none());
    assert!(reconnected.replicas[0].blocked.is_none());
    Ok(())
}

#[test]
fn test_replacement_policy_requires_a_cluster_service_and_rejects_unknown_choices() -> Result {
    for (kind, placement) in [
        ("service", serde_json::json!({"mode":"local"})),
        ("job", serde_json::json!({"mode":"cluster"})),
    ] {
        let spec: Spec = serde_json::from_value(serde_json::json!({
            "name":"invalid", "kind":kind, "image":"base", "egress":"none",
            "placement":placement, "failover":"replace_unreachable"
        }))?;
        assert!(Valid::create(spec).is_err());
    }
    assert!(
        serde_json::from_value::<Spec>(serde_json::json!({
            "name":"invalid", "kind":"service", "image":"base", "failover":"always"
        }))
        .is_err()
    );
    Ok(())
}

#[test]
fn test_failover_policy_changes_preserve_the_template_and_do_not_reassert_old_receipts() -> Result {
    let mut store = testing::store()?;
    let id = NodeId::new();
    let original: Spec = serde_json::from_value(serde_json::json!({
        "name":"retained", "kind":"service", "image":"base", "egress":"none",
        "placement":{"mode":"cluster"}
    }))?;
    let request = RequestId::new();
    let workload =
        store.deploy_workload(request, Valid::create(original.clone())?, UnixMillis::now())?;
    bind(&mut store, &workload, id)?;
    let before = store.find_workload("retained")?;
    let offline = worker(id, false);
    store.observe_worker_availability(1, &time("a", 0), slice::from_ref(&offline))?;
    store.observe_worker_availability(1, &time("a", 30_000), &[offline])?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    let mut replacement = original.clone();
    replacement.failover = FailoverPolicy::ReplaceUnreachable;
    assert!(matches!(
        store.deploy_workload(
            request,
            Valid::create(replacement.clone())?,
            UnixMillis::now()
        ),
        Err(ref error) if error.category() == Category::Conflict
    ));
    let changed = store.deploy_workload(
        RequestId::new(),
        Valid::create(replacement)?,
        UnixMillis::now(),
    )?;
    assert_eq!(changed.revision, before.revision);
    assert_eq!(changed.template_generation, before.template_generation);
    assert_eq!(changed.replicas[0].state, before.replicas[0].state);
    assert_eq!(changed.generation, before.generation + 1);
    assert_eq!(
        store
            .deploy_workload(request, Valid::create(original)?, UnixMillis::now())?
            .failover,
        FailoverPolicy::ReplaceUnreachable
    );
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    let replaced = store.find_workload("retained")?;
    assert_eq!(replaced.revision, before.revision);
    assert!(
        replaced
            .replicas
            .iter()
            .any(|replica| matches!(replica.state, State::Retiring { .. }))
    );
    assert!(
        replaced
            .replicas
            .iter()
            .any(|replica| replica.state == State::Pending)
    );
    Ok(())
}

fn running_on(store: &mut ControllerStore, node: NodeId, name: &str) -> Result<Instance> {
    let instance = store
        .create_instance(NewInstance {
            placement: crate::Placement::Worker(node),
            ..NewInstance::new(RequestId::new(), testing::spec(name))
        })?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
    )?;
    Ok(store.find_instance(instance.id)?)
}

#[test]
fn test_a_forgotten_worker_fails_its_executions_loses_its_volumes_and_takes_no_work() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let running = running_on(&mut store, node, "running")?;
    let volume = store.create_volume_on(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        Some(node),
    )?;
    store.observe_volume(volume.id, volume::State::Ready)?;
    assert!(!store.remote_restart_ready(&running)?);

    let request = RequestId::new();
    let lost = store.forget_worker(node, request, UnixMillis::from_ms(1))?;
    assert_eq!(lost.instances, vec![running.id]);
    assert_eq!(lost.volumes, vec![volume.id]);
    assert_eq!(
        store.forget_worker(node, RequestId::new(), UnixMillis::from_ms(2))?,
        lost
    );

    let failed = store.find_instance(running.id)?;
    assert!(matches!(
        &failed.observed,
        ObservedState::Failed { reason, .. } if reason == WORKER_LOST
    ));
    assert!(store.remote_restart_ready(&failed)?);
    assert!(store.remote_completion_ready(&failed)?);
    // Removal finishes without the worker's cleanup proof.
    store.request_operation(running.id, RequestId::new(), OperationKind::Remove)?;
    store.settle_lost_workers()?;
    assert_eq!(
        store.find_instance(running.id)?.observed,
        ObservedState::Removed
    );
    assert_eq!(store.find_volume("data")?.state, volume::State::Lost);
    assert!(admit(&store.connection, node).is_err());
    assert!(
        store
            .create_volume_on(
                RequestId::new(),
                Valid::create(volume::Spec {
                    name: valid_name("more"),
                    ..volume.spec.clone()
                })?,
                Some(node),
            )
            .is_err()
    );

    // Removing a lost volume finishes without its worker.
    store.remove_volume("data", RequestId::new())?;
    store.settle_lost_workers()?;
    assert_eq!(store.find_volume(volume.id)?.state, volume::State::Removed);
    Ok(())
}

#[test]
fn test_services_on_a_forgotten_worker_come_back_elsewhere_with_restored_volumes() -> Result {
    use capsid_model::{
        relocation::{self, MoveRequest},
        volume::backup::{CreateRequest, RestoreRequest},
    };

    let mut store = testing::store()?;
    let (lost, other) = (NodeId::new(), NodeId::new());
    let data = store.create_volume_on(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        Some(lost),
    )?;
    store.observe_volume(data.id, volume::State::Ready)?;
    let backup = store.create_backup(
        "data",
        &CreateRequest {
            request_id: RequestId::new(),
            name: None,
        },
        UnixMillis::from_ms(1),
    )?;
    store.finish_backup(backup.id, UnixMillis::from_ms(2))?;
    let mut services = Vec::new();
    for (name, mounts) in [
        (
            "stateful",
            vec![serde_json::json!({"volume":"data","target":"/data"})],
        ),
        ("web", vec![]),
    ] {
        let spec: Spec = serde_json::from_value(serde_json::json!({
            "name":name,"kind":"service","image":"base","egress":"none",
            "update":{"strategy":"stop_before_start"},
            "placement":{"mode":"cluster"},"mounts":mounts
        }))?;
        let workload =
            store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
        let instances = bind(&mut store, &workload, lost)?;
        services.push((workload, instances.into_iter().next().ok_or("no replica")?));
    }
    let (stateful, replica) = services.remove(0);
    let (web, _) = services.remove(0);
    assert!(store.recovery_moves()?.is_empty());

    store.forget_worker(lost, RequestId::new(), UnixMillis::from_ms(3))?;
    // A stateless replica is replaced right away; the stateful one waits for
    // a move that restores its volume.
    store.reconcile_workload(web.id, UnixMillis::now())?;
    let current = store.find_workload(web.id)?;
    assert!(
        current
            .replicas
            .iter()
            .any(|r| matches!(r.state, State::Retiring { .. }))
    );
    assert!(current.replicas.iter().any(|r| r.state == State::Pending));
    store.reconcile_workload(stateful.id, UnixMillis::now())?;
    assert!(matches!(
        store.find_workload(stateful.id)?.replicas[0].state,
        State::Bound { .. }
    ));
    let found = store.recovery_moves()?;
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].id, replica.id);

    let record = store.create_relocation(
        replica.id.to_string(),
        &MoveRequest {
            request_id: RequestId::new(),
            node: Some(other),
            force: false,
        },
        None,
    )?;
    assert_eq!(record.workload, Some(stateful.id));
    assert_eq!(record.name, "stateful");
    assert_eq!(record.state, relocation::State::Stopping);
    assert!(store.recovery_moves()?.is_empty());

    let restored = store.restore_volume(
        data.id.to_string(),
        &RestoreRequest {
            request_id: record.volumes[0].request_id,
            backup: backup.id.to_string(),
            node: Some(other),
        },
        Some(other),
        Some(replica.id),
    )?;
    store.observe_volume(restored.id, volume::State::Ready)?;
    store.advance_volume_moves()?;
    assert_eq!(store.find_volume("data")?.id, restored.id);

    store.remap_service(&record, UnixMillis::now())?;
    store.remap_service(&record, UnixMillis::now())?;
    let current = store.find_workload(stateful.id)?;
    assert_ne!(current.revision, stateful.revision);
    let revision = store.find_workload_revision(current.revision)?;
    assert_eq!(revision.mounts[0].volume, restored.id);
    assert_eq!(current.replicas.len(), 2);
    assert!(
        current
            .replicas
            .iter()
            .any(|r| r.run_request == record.replacement_request && r.state == State::Pending)
    );
    Ok(())
}

#[test]
fn test_a_running_service_moves_its_volume_and_its_replica_to_another_worker() -> Result {
    use capsid_model::relocation::{self, MoveRequest};

    let mut store = testing::store()?;
    let (from, to) = (NodeId::new(), NodeId::new());
    let data = store.create_volume_on(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        Some(from),
    )?;
    store.observe_volume(data.id, volume::State::Ready)?;
    let data = store.find_volume(data.id)?;
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"stateful","kind":"service","image":"base","egress":"none",
        "update":{"strategy":"stop_before_start"},
        "placement":{"mode":"cluster"},"mounts":[{"volume":"data","target":"/data"}]
    }))?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let replica = bind(&mut store, &workload, from)?.remove(0);
    // The service's own references do not keep the volume in place, but
    // only a stopped replica lets it move.
    assert!(!store.volume_movable(&data, Some(replica.id))?);
    assert!(!store.volume_movable(&data, None)?);

    let record = store.create_relocation(
        replica.id.to_string(),
        &MoveRequest {
            request_id: RequestId::new(),
            node: Some(to),
            force: false,
        },
        None,
    )?;
    assert_eq!(record.state, relocation::State::Stopping);
    store.request_operation(replica.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        replica.id,
        replica.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(store.volume_movable(&data, Some(replica.id))?);
    let moved = store.move_volume(
        data.id.to_string(),
        &MoveRequest {
            request_id: record.volumes[0].request_id,
            node: Some(to),
            force: false,
        },
        to,
        Some(replica.id),
    )?;
    store.observe_volume(moved.id, volume::State::Ready)?;
    store.advance_volume_moves()?;
    store.remap_service(&record, UnixMillis::now())?;
    let current = store.find_workload(workload.id)?;
    let revision = store.find_workload_revision(current.revision)?;
    assert_eq!(revision.mounts[0].volume, moved.id);
    // The stopped replica retires; the workload keeps no manual stop on the
    // replacement.
    assert!(
        current
            .replicas
            .iter()
            .any(|r| matches!(r.state, State::Retiring { .. }))
    );
    Ok(())
}

#[test]
fn test_a_stateful_replica_on_a_forgotten_worker_comes_back_with_its_ordinal() -> Result {
    use capsid_model::{
        relocation::MoveRequest,
        volume::backup::{CreateRequest, RestoreRequest},
    };

    let mut store = testing::store()?;
    let (lost, other) = (NodeId::new(), NodeId::new());
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"db","kind":"service","image":"base","egress":"none","replicas":2,
        "placement":{"mode":"cluster"},"volumes":{"data":{"size_mib":32,"path":"/data"}}
    }))?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let revision = store.find_workload_revision(workload.revision)?;
    let mut instances = Vec::new();
    for replica in &workload.replicas {
        store.create_replica_volumes(workload.id, &revision.spec, replica.ordinal, Some(lost))?;
        let name = format!("db-data-{}", replica.ordinal);
        store.observe_volume(store.find_volume(name.as_str())?.id, volume::State::Ready)?;
        let backup = store.create_backup(
            name.as_str(),
            &CreateRequest {
                request_id: RequestId::new(),
                name: None,
            },
            UnixMillis::from_ms(1),
        )?;
        store.finish_backup(backup.id, UnixMillis::from_ms(2))?;
        let ClaimVolumes::Ready(mounts) =
            store.replica_volumes(&workload, &revision.spec, replica.ordinal)?
        else {
            return Err("the replica's volume is not ready".into());
        };
        let mut run = revision.spec.run(revision.id);
        run.name = Name::workload_run(replica.run_request.as_uuid());
        let mut spec: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":run.name,"image":format!("sha256:{}", "a".repeat(64)),"argv":["/bin/true"],
            "environment":{},"resources":run.launch.resources
        }))?;
        spec.mounts = mounts;
        let created = store
            .create_instance(
                NewInstance::new(replica.run_request, spec)
                    .run(NamedCreation {
                        run,
                        manifest: format!("sha256:{}", "b".repeat(64)).parse()?,
                    })
                    .on(lost),
            )?
            .instance;
        store.observe_replica(
            workload.id,
            replica.id,
            &State::Pending,
            State::Bound {
                instance: created.id,
            },
            UnixMillis::now(),
        )?;
        instances.push((replica.ordinal, created));
    }

    store.forget_worker(lost, RequestId::new(), UnixMillis::from_ms(3))?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    let found = store.recovery_moves()?;
    assert_eq!(found.len(), 2);

    let (ordinal, instance) = instances.pop().ok_or("no replica")?;
    let record = store.create_relocation(
        instance.id.to_string(),
        &MoveRequest {
            request_id: RequestId::new(),
            node: Some(other),
            force: false,
        },
        None,
    )?;
    let name = format!("db-data-{ordinal}");
    let old = store.find_volume(name.as_str())?;
    let backup = store.list_backups(Some(old.id))?.remove(0);
    let restored = store.restore_volume(
        old.id.to_string(),
        &RestoreRequest {
            request_id: record.volumes[0].request_id,
            backup: backup.id.to_string(),
            node: Some(other),
        },
        Some(other),
        Some(instance.id),
    )?;
    store.observe_volume(restored.id, volume::State::Ready)?;
    store.advance_volume_moves()?;
    let current = store.find_volume(name.as_str())?;
    assert_eq!(current.id, restored.id);
    assert_eq!(current.owner, old.owner);

    // Claims resolve by name, so the other replica keeps its revision.
    store.remap_service(&record, UnixMillis::now())?;
    let current = store.find_workload(workload.id)?;
    assert_eq!(current.revision, workload.revision);
    let replacement = current
        .replicas
        .iter()
        .find(|r| r.run_request == record.replacement_request)
        .ok_or("no replacement")?;
    assert_eq!(replacement.ordinal, ordinal);
    assert_eq!(replacement.state, State::Pending);
    Ok(())
}
