use std::{fs, slice};

use capsid_authority::Authority;
use capsid_core::{Category, len_u64, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, Instance, InstanceSpec, Name, NamedCreation, ObservedState, OperationKind,
    SleepReason, Valid,
    relocation::{self, MoveRequest, Relocation, Restored, VolumeMove},
    time::UnixMillis,
    volume::backup::{CreateRequest, RestoreRequest},
    workload::{FailoverPolicy, MAX_OWNED_REPLICAS, Spec, State, Workload},
};

use crate::{
    ClaimVolumes, NewInstance,
    controller::failure::*,
    testing::{self, candidate, new_instance, valid_name, workers::Workers},
};

fn worker(node: NodeId, online: bool) -> WorkerPresence {
    WorkerPresence {
        node,
        online,
        reported: true,
    }
}

#[test]
fn test_loss_requires_continuous_grace_and_a_new_controller_restarts_suspicion() -> Result {
    let mut store = testing::store()?;
    let id = NodeId::new();
    let offline = worker(id, false);
    store.observe_worker_availability(1, 1000, slice::from_ref(&offline))?;
    let original = store.list_worker_losses()?.remove(0);
    store.observe_worker_availability(1, 30_999, slice::from_ref(&offline))?;
    assert!(store.worker_unavailable(id)?.is_none());
    store.observe_worker_availability(2, 31_000, slice::from_ref(&offline))?;
    let restarted = store.list_worker_losses()?.remove(0);
    assert_ne!(restarted.incident, original.incident);
    assert_eq!(restarted.phase, Phase::Suspected);
    store.observe_worker_availability(2, 60_999, slice::from_ref(&offline))?;
    assert!(store.worker_unavailable(id)?.is_none());
    store.observe_worker_availability(2, 61_000, slice::from_ref(&offline))?;
    let unavailable = store.worker_unavailable(id)?.ok_or("loss did not mature")?;
    // A worker found lost stays lost under the next controller, whose clock
    // may be behind.
    store.observe_worker_availability(3, 0, slice::from_ref(&offline))?;
    assert_eq!(store.worker_unavailable(id)?, Some(unavailable));
    store.observe_worker_availability(3, 1, &[worker(id, true)])?;
    assert_eq!(store.list_worker_losses()?, []);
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
                new_instance(replica.run_request, spec)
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
            UnixMillis::now(),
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
        serde_json::json!({"name":"service","kind":"service","image":"base","replicas":2,"egress":"none","failover":"replace_unreachable"}),
    )?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    // Each loss adds a replacement for both replicas, until there is no room.
    for incident in 0..len_u64(MAX_OWNED_REPLICAS / 2) {
        let id = NodeId::new();
        let current = store.find_workload("service")?;
        bind(&mut store, &current, id)?;
        let offline = worker(id, false);
        let begin = incident * 60_000;
        store.observe_worker_availability(1, begin, slice::from_ref(&offline))?;
        store.observe_worker_availability(1, begin + 30_000, slice::from_ref(&offline))?;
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
        serde_json::json!({"name":"service","kind":"service","image":"base","replicas":2,"egress":"none","failover":"replace_unreachable"}),
    )?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let old = bind(&mut store, &workload, id)?;
    let offline = worker(id, false);
    store.observe_worker_availability(1, 0, slice::from_ref(&offline))?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    assert_eq!(store.find_workload("service")?.replicas.len(), 2);
    store.observe_worker_availability(1, 30_000, slice::from_ref(&offline))?;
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
    let volume = store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        id,
        UnixMillis::now(),
    )?;
    store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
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
            serde_json::json!({"name":name,"kind":kind,"image":"base","egress":"none","failover":if kind == "service" { "replace_unreachable" } else { "retain" },"mounts":mounts}),
        )?;
        let workload =
            store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
        let instances = bind(&mut store, &workload, id)?;
        if name == "stopped" {
            store.request_operation(
                instances[0].id,
                RequestId::new(),
                OperationKind::Stop,
                UnixMillis::now(),
            )?;
        }
        owners.push((workload, instances));
    }
    let offline = worker(id, false);
    store.observe_worker_availability(1, 0, slice::from_ref(&offline))?;
    store.observe_worker_availability(1, 30_000, slice::from_ref(&offline))?;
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
        "name":"retained", "kind":"service", "image":"base", "egress":"none"
    }))?;
    assert_eq!(spec.failover, FailoverPolicy::Retain);
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let instances = bind(&mut store, &workload, id)?;
    let before = store.find_workload("retained")?;
    let offline = worker(id, false);
    store.observe_worker_availability(1, 0, slice::from_ref(&offline))?;
    store.observe_worker_availability(1, 90_000, &[offline])?;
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
    store.observe_worker_availability(2, 0, &[worker(id, true)])?;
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
fn test_replacement_policy_requires_a_service_and_rejects_unknown_choices() -> Result {
    let job: Spec = serde_json::from_value(serde_json::json!({
        "name":"invalid", "kind":"job", "image":"base", "egress":"none",
        "failover":"replace_unreachable"
    }))?;
    assert!(Valid::create(job).is_err());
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
        "name":"retained", "kind":"service", "image":"base", "egress":"none"
    }))?;
    let request = RequestId::new();
    let workload =
        store.deploy_workload(request, Valid::create(original.clone())?, UnixMillis::now())?;
    bind(&mut store, &workload, id)?;
    let before = store.find_workload("retained")?;
    let offline = worker(id, false);
    store.observe_worker_availability(1, 0, slice::from_ref(&offline))?;
    store.observe_worker_availability(1, 30_000, &[offline])?;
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
            ..new_instance(RequestId::new(), testing::spec(name))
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
        UnixMillis::now(),
    )?;
    Ok(store.find_instance(instance.id)?)
}

#[test]
fn test_a_forgotten_worker_fails_its_executions_loses_its_volumes_and_takes_no_work() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let running = running_on(&mut store, node, "running")?;
    let volume = store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        node,
        UnixMillis::now(),
    )?;
    store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
    assert!(!store.restart_ready(&running)?);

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
    assert!(store.restart_ready(&failed)?);
    assert!(store.completion_ready(&failed)?);
    // Removal finishes without the worker's cleanup proof.
    store.request_operation(
        running.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    store.settle_lost_workers(UnixMillis::now())?;
    assert_eq!(
        store.find_instance(running.id)?.observed,
        ObservedState::Removed
    );
    assert_eq!(store.find_volume("data")?.state, volume::State::Lost);
    assert!(admit(&store.connection, node).is_err());
    assert!(
        store
            .create_volume(
                RequestId::new(),
                Valid::create(volume::Spec {
                    name: valid_name("more"),
                    ..volume.spec.clone()
                })?,
                node,
                UnixMillis::now()
            )
            .is_err()
    );

    // Removing a lost volume finishes without its worker.
    store.remove_volume("data", RequestId::new(), UnixMillis::now())?;
    store.settle_lost_workers(UnixMillis::now())?;
    assert_eq!(store.find_volume(volume.id)?.state, volume::State::Removed);
    Ok(())
}

#[test]
fn test_services_on_a_forgotten_worker_come_back_elsewhere_with_restored_volumes() -> Result {
    let mut store = testing::store()?;
    let (lost, other) = (NodeId::new(), NodeId::new());
    let data = store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        lost,
        UnixMillis::now(),
    )?;
    store.observe_volume(data.id, volume::State::Ready, UnixMillis::now())?;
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
            "update":{"strategy":"stop_before_start"},"mounts":mounts
        }))?;
        let workload =
            store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
        let instances = bind(&mut store, &workload, lost)?;
        services.push((workload, instances.into_iter().next().ok_or("no replica")?));
    }
    let (stateful, replica) = services.remove(0);
    let (web, _) = services.remove(0);
    assert_eq!(store.recovery_moves()?, []);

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
    assert_eq!(found[0].instance.id, replica.id);

    let record = recovered(&mut store, &replica, other)?;
    assert_eq!(record.workload, Some(stateful.id));
    assert_eq!(record.name, "stateful");
    let restored = store.find_volume("data")?;
    assert_ne!(restored.id, data.id);

    // The service keeps its replica, whose revision names the new volume.
    let current = store.find_workload(stateful.id)?;
    assert_eq!(current.revision, stateful.revision);
    assert_eq!(current.replicas, store.find_workload(stateful.id)?.replicas);
    let revision = store.find_workload_revision(current.revision)?;
    assert_eq!(revision.mounts[0].volume, restored.id);
    let instance = store.find_instance(replica.id)?;
    assert_eq!(instance.worker, other);
    assert_eq!(instance.desired, DesiredState::Running);
    assert_eq!(instance.spec.mounts[0].volume, restored.id);
    Ok(())
}

// Takes a replica from a lost worker to `node` with its volumes from backups.
fn recovered(store: &mut ControllerStore, replica: &Instance, node: NodeId) -> Result<Relocation> {
    let request = MoveRequest {
        request_id: RequestId::new(),
        node: Some(node),
        force: false,
    };
    let record = store.move_instance(replica.id, &request, UnixMillis::now())?;
    let mut next = Relocation {
        wake: true,
        state: relocation::State::Copying,
        ..record.clone()
    };
    for mount in &replica.spec.mounts {
        let backup = store.list_backups(Some(mount.volume))?.remove(0);
        let request = RestoreRequest {
            request_id: RequestId::new(),
            backup: backup.id.to_string(),
            node: Some(node),
        };
        let restored = store.restore_volume(
            mount.volume,
            &request,
            node,
            Some(replica.id),
            UnixMillis::now(),
        )?;
        store.observe_volume(restored.id, volume::State::Ready, UnixMillis::now())?;
        next.volumes.push(VolumeMove {
            from: mount.volume,
            request_id: request.request_id,
            to: Some(restored.id),
            restored: Some(Restored {
                backup: backup.id,
                taken_at: backup.taken_at,
            }),
        });
    }

    store.advance_volume_moves(UnixMillis::now())?;
    assert!(store.advance_relocation(&record, &next)?);
    let next = store.copy_for_relocation(&next, UnixMillis::now())?;
    assert!(store.relocation_copied(&next)?);
    Ok(store.hand_over_relocation(&next, &[candidate(node)], UnixMillis::now())?)
}

#[test]
fn test_a_service_keeps_its_replica_when_that_moves_with_its_volume() -> Result {
    let mut store = testing::store()?;
    let (from, to) = (NodeId::new(), NodeId::new());
    let data = store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        from,
        UnixMillis::now(),
    )?;
    store.observe_volume(data.id, volume::State::Ready, UnixMillis::now())?;
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"stateful","kind":"service","image":"base","egress":"none",
        "update":{"strategy":"stop_before_start"},"mounts":[{"volume":"data","target":"/data"}]
    }))?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let replica = bind(&mut store, &workload, from)?.remove(0);
    let mut workers = Workers::default();
    workers.run(&mut store, from)?;
    let request = MoveRequest {
        request_id: RequestId::new(),
        node: Some(to),
        force: false,
    };
    let record = store.move_instance(replica.id, &request, UnixMillis::now())?;
    let asleep = store.sleep_instance(
        replica.id,
        RequestId::new(),
        SleepReason::Moving,
        UnixMillis::now(),
    )?;
    workers.run(&mut store, from)?;
    let next = Relocation {
        checkpoint: asleep.sleep.map(|sleep| sleep.checkpoint),
        volumes: vec![VolumeMove {
            from: data.id,
            request_id: RequestId::new(),
            to: None,
            restored: None,
        }],
        wake: true,
        state: relocation::State::Copying,
        ..record.clone()
    };
    assert!(store.advance_relocation(&record, &next)?);
    let next = store.copy_for_relocation(&next, UnixMillis::now())?;
    for node in [from, to] {
        Workers::run_volumes(&mut store, node)?;
    }
    Workers::run_copies(&mut store, to)?;
    let next = store.hand_over_relocation(&next, &[candidate(to)], UnixMillis::now())?;
    workers.run(&mut store, to)?;
    assert!(store.land_relocation(&next, UnixMillis::now())?.is_some());

    let current = store.find_workload(workload.id)?;
    assert_eq!(current.replicas.len(), 1);
    assert_eq!(
        current.replicas[0].state,
        State::Bound {
            instance: replica.id
        }
    );
    let revision = store.find_workload_revision(current.revision)?;
    assert_eq!(current.revision, workload.revision);
    assert_eq!(revision.mounts[0].volume, store.find_volume("data")?.id);
    assert!(store.find_instance(replica.id)?.serves_traffic());
    Ok(())
}

#[test]
fn test_a_stateful_replica_on_a_forgotten_worker_comes_back_with_its_ordinal() -> Result {
    let mut store = testing::store()?;
    let (lost, other) = (NodeId::new(), NodeId::new());
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"db","kind":"service","image":"base","egress":"none","replicas":2,"volumes":{"data":{"size_mib":32,"path":"/data"}}
    }))?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let revision = store.find_workload_revision(workload.revision)?;
    let mut instances = Vec::new();
    for replica in &workload.replicas {
        store.create_replica_volumes(
            workload.id,
            &revision.spec,
            replica.ordinal,
            lost,
            UnixMillis::now(),
        )?;
        let name = format!("db-data-{}", replica.ordinal);
        store.observe_volume(
            store.find_volume(name.as_str())?.id,
            volume::State::Ready,
            UnixMillis::now(),
        )?;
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
                new_instance(replica.run_request, spec)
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
    let name = format!("db-data-{ordinal}");
    let old = store.find_volume(name.as_str())?;
    recovered(&mut store, &instance, other)?;
    let current = store.find_volume(name.as_str())?;
    assert_ne!(current.id, old.id);
    assert_eq!(current.owner, old.owner);

    let current = store.find_workload(workload.id)?;
    assert_eq!(current.revision, workload.revision);
    let replica = current
        .replicas
        .iter()
        .find(|replica| replica.ordinal == ordinal)
        .ok_or("no replica")?;
    assert_eq!(
        replica.state,
        State::Bound {
            instance: instance.id
        }
    );
    Ok(())
}
