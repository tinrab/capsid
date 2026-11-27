use std::{fs, slice};

use cell_model::{
    DesiredState, Instance, InstanceSpec, NamedCreation, ObservedState, OperationKind,
    time::UnixMillis,
    Name,
};

use super::*;
use crate::{
    cluster::{Availability, Node},
    host::StateLayout,
    store::NewInstance,
    testing::{Result, valid_name},
    workload::{FailoverPolicy, MAX_OWNED_REPLICAS, Spec, State, Workload},
};

fn node(id: NodeId, availability: Availability) -> std::result::Result<Node, serde_json::Error> {
    serde_json::from_value(
        serde_json::json!({"id":id,"role":"worker","availability":availability,"agent":null,"controller_epoch":1,"last_sequence":1,"observation_age_ms":0,"report":{"id":id,"boot_id":"worker-boot","architecture":"x86_64","operating_system":"linux","runtimes":["firecracker"],"diagnostic_unjailed":true,"capacity":{"logical_cpus":8,"memory_total_mib":8192,"memory_available_mib":8192,"storage_total_bytes":10000000000u64,"storage_available_bytes":10000000000u64}}}),
    )
}

fn time(boot: &str, millis: u64) -> BootTime {
    BootTime {
        boot_id: boot.into(),
        ms: millis,
    }
}

#[test]
fn test_loss_requires_continuous_grace_and_a_new_controller_or_boot_restarts_suspicion() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let id = NodeId::new();
    let offline = node(id, Availability::Offline)?;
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
    store.observe_worker_availability(3, &time("c", 1), &[node(id, Availability::Online)?])?;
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
            serde_json::json!({"name":run.name,"image":"a".repeat(64),"argv":["/bin/true"],"environment":{},"resources":run.launch.resources}),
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
        )?;
        store.observe_instance(
            created.id,
            created.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
            },
        )?;
        instances.push(created);
    }
    Ok(instances)
}

#[test]
fn test_repeated_losses_stop_at_the_owned_replica_bound_instead_of_forgetting_cleanup_debt()
-> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let spec: Spec = serde_json::from_value(
        serde_json::json!({"name":"service","kind":"service","image":"base","replicas":2,"egress":"none","failover":"replace_unreachable","placement":{"mode":"cluster"}}),
    )?;
    let workload = store.deploy_workload(RequestId::new(), spec)?;
    for incident in 0..32 {
        let id = NodeId::new();
        let current = store.find_workload("service")?;
        bind(&mut store, &current, id)?;
        let offline = node(id, Availability::Offline)?;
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
                    .is_some_and(|s| s.contains("ownership bound")))
            .count(),
        2
    );
    Ok(())
}

#[test]
fn test_replacement_restores_multiple_replica_slots_without_forgetting_old_ownership() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let id = NodeId::new();
    let spec: Spec = serde_json::from_value(
        serde_json::json!({"name":"service","kind":"service","image":"base","replicas":2,"egress":"none","failover":"replace_unreachable","placement":{"mode":"cluster"}}),
    )?;
    let workload = store.deploy_workload(RequestId::new(), spec)?;
    let old = bind(&mut store, &workload, id)?;
    let offline = node(id, Availability::Offline)?;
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
    assert!(identity["CELL_REPLICA"].starts_with("service-"));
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
    let store = ControllerStore::open(&path)?;
    assert_eq!(store.find_workload("service")?, replaced);
    assert!(store.worker_unavailable(id)?.is_some());
    Ok(())
}

#[test]
fn test_volumes_jobs_and_manual_stops_never_turn_into_fresh_stateless_execution() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let id = NodeId::new();
    let volume = store.create_volume_on(
        RequestId::new(),
        cell_model::volume::VolumeSpec {
            runtime: Default::default(),
            filesystem: cell_model::volume::Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        },
        Some(id),
    )?;
    store.observe_volume(volume.id, cell_model::volume::VolumeState::Ready)?;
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
        let workload = store.deploy_workload(RequestId::new(), spec)?;
        let instances = bind(&mut store, &workload, id)?;
        if name == "stopped" {
            store.request_operation(instances[0].id, RequestId::new(), OperationKind::Stop)?;
        }
        owners.push((workload, instances));
    }
    let offline = node(id, Availability::Offline)?;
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
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let id = NodeId::new();
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"retained", "kind":"service", "image":"base", "egress":"none",
        "placement":{"mode":"cluster"}
    }))?;
    assert_eq!(spec.failover, FailoverPolicy::Retain);
    let workload = store.deploy_workload(RequestId::new(), spec)?;
    let instances = bind(&mut store, &workload, id)?;
    let before = store.find_workload("retained")?;
    let offline = node(id, Availability::Offline)?;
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
            .is_some_and(|reason| reason.contains("retaining"))
    );
    assert_eq!(
        store.find_instance(instances[0].id.to_string())?.desired,
        DesiredState::Running
    );
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    assert_eq!(store.find_workload("retained")?, retained);
    store.observe_worker_availability(2, &time("b", 0), &[node(id, Availability::Online)?])?;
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
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    for (kind, placement) in [
        ("service", serde_json::json!({"mode":"local"})),
        ("job", serde_json::json!({"mode":"cluster"})),
    ] {
        let spec: Spec = serde_json::from_value(serde_json::json!({
            "name":"invalid", "kind":kind, "image":"base", "egress":"none",
            "placement":placement, "failover":"replace_unreachable"
        }))?;
        assert!(store.deploy_workload(RequestId::new(), spec).is_err());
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
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let id = NodeId::new();
    let original: Spec = serde_json::from_value(serde_json::json!({
        "name":"retained", "kind":"service", "image":"base", "egress":"none",
        "placement":{"mode":"cluster"}
    }))?;
    let request = RequestId::new();
    let workload = store.deploy_workload(request, original.clone())?;
    bind(&mut store, &workload, id)?;
    let before = store.find_workload("retained")?;
    let offline = node(id, Availability::Offline)?;
    store.observe_worker_availability(1, &time("a", 0), slice::from_ref(&offline))?;
    store.observe_worker_availability(1, &time("a", 30_000), &[offline])?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    let mut replacement = original.clone();
    replacement.failover = FailoverPolicy::ReplaceUnreachable;
    assert!(matches!(
        store.deploy_workload(request, replacement.clone()),
        Err(StoreError::Conflict(_))
    ));
    let changed = store.deploy_workload(RequestId::new(), replacement)?;
    assert_eq!(changed.revision, before.revision);
    assert_eq!(changed.template_generation, before.template_generation);
    assert_eq!(changed.replicas[0].state, before.replicas[0].state);
    assert_eq!(changed.generation, before.generation + 1);
    assert_eq!(
        store.deploy_workload(request, original)?.failover,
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
