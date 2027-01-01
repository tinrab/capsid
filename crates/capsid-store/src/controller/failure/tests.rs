use std::slice;

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, Instance, InstanceSpec, Name, ObservedState, OperationKind, Valid,
    relocation::{self, MoveRequest, Relocation, Restored, VolumeMove},
    time::UnixMillis,
    volume::backup::{CreateRequest, RestoreRequest},
    workload::{FailoverPolicy, Replica, Spec, State, Workload},
};

use crate::{
    ClaimVolumes,
    controller::{failure::*, saves},
    testing::{self, backup_content, candidate, new_instance, valid_name},
};

fn worker(node: NodeId, online: bool) -> WorkerPresence {
    WorkerPresence {
        node,
        online,
        reported: true,
        leaving_ms: None,
    }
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
            .create_instance(new_instance(replica.run_request, spec).run(run).on(node))?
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
                changes: 0,
            },
            UnixMillis::now(),
        )?;
        instances.push(created);
    }
    Ok(instances)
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

fn running_on(store: &mut ControllerStore, node: NodeId, name: &str) -> Result<Instance> {
    let instance = new_instance(RequestId::new(), testing::spec(name)).on(node);
    testing::running_instance(store, instance)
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
    store.finish_backup(backup.id, backup_content(), UnixMillis::from_ms(2))?;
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
            size_mib: None,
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

// Runs a replica of a stateful workload on `node`, with its volumes there.
fn bind_stateful(
    store: &mut ControllerStore,
    workload: &Workload,
    replica: &Replica,
    node: NodeId,
) -> Result<Instance> {
    let revision = store.find_workload_revision(workload.revision)?;
    let (template, ordinal) = (&revision.spec, replica.ordinal);
    store.create_replica_volumes(workload.id, template, ordinal, node, UnixMillis::now())?;
    let name = format!("{}-data-{ordinal}", workload.name);
    let volume = store.find_volume(name.as_str())?;
    store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
    let ClaimVolumes::Ready { mounts, rebuild } =
        store.replica_volumes(workload, template, ordinal)?
    else {
        return Err("the replica's volume is not ready".into());
    };
    let mut run = template.run(revision.id);
    run.name = Name::workload_run(replica.run_request.as_uuid());
    let mut spec: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":run.name,"image":format!("sha256:{}", "a".repeat(64)),"argv":["/bin/true"],
        "environment":{},"resources":run.launch.resources
    }))?;
    spec.mounts = mounts;
    spec.rebuild = rebuild;
    let instance = store
        .create_instance(new_instance(replica.run_request, spec).run(run).on(node))?
        .instance;
    store.observe_replica(
        workload.id,
        replica.id,
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
        UnixMillis::now(),
    )?;
    Ok(instance)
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
    let mut instances = Vec::new();
    for replica in &workload.replicas {
        let instance = bind_stateful(&mut store, &workload, replica, lost)?;
        let backup = store.create_backup(
            instance.spec.mounts[0].volume,
            &CreateRequest {
                request_id: RequestId::new(),
                name: None,
            },
            UnixMillis::from_ms(1),
        )?;
        store.finish_backup(backup.id, backup_content(), UnixMillis::from_ms(2))?;
        instances.push((replica.ordinal, instance));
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

#[test]
fn test_a_replica_with_rebuildable_volumes_is_replaced_once_its_lease_has_ended() -> Result {
    let mut store = testing::store()?;
    let (away, other) = (NodeId::new(), NodeId::new());
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"db","kind":"service","image":"base","egress":"none","runtime":"firecracker",
        "failover":"replace_unreachable",
        "volumes":{"data":{"size_mib":32,"path":"/data","rebuild":true}}
    }))?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let first = bind_stateful(&mut store, &workload, &workload.replicas[0], away)?;
    let old = store.find_volume(first.spec.mounts[0].volume)?;
    assert_eq!(old.replaced, 0);
    assert_eq!(saves::leased(&store.authority(), away)?, [first.attempt]);

    // It keeps its place for as long as it may still run.
    let offline = worker(away, false);
    store.observe_worker_availability(1, 0, slice::from_ref(&offline))?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    let waiting = store.find_workload(workload.id)?;
    assert!(matches!(
        waiting.replicas[..],
        [Replica {
            state: State::Bound { .. },
            ..
        }]
    ));

    store.observe_worker_availability(1, 30_000, &[offline])?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    let current = store.find_workload(workload.id)?;
    let next = current
        .replicas
        .iter()
        .find(|replica| replica.state == State::Pending)
        .ok_or("nothing took the replica's place")?;
    assert_eq!(next.ordinal, 0);
    assert!(store.find_volume(old.id)?.spare);

    let second = bind_stateful(&mut store, &current, next, other)?;
    let new = store.find_volume(second.spec.mounts[0].volume)?;
    assert_ne!(new.id, old.id);
    assert_eq!((new.owner, new.replaced), (old.owner, 1));

    // The first one gets no lease again when its worker comes back.
    store.observe_worker_availability(1, 40_000, &[worker(away, true)])?;
    assert_eq!(saves::leased(&store.authority(), away)?, []);
    Ok(())
}
