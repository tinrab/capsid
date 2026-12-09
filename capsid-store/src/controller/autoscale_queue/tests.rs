use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, Instance, InstanceSpec, Name, NamedCreation, ObservedState, ObserverId, ReporterId,
    RequestId, Valid,
    autoscale::{Action, Demand, queue::Activity},
    time::UnixMillis,
    workload::{Spec, State as ReplicaState},
};

use crate::{NewInstance, controller::autoscale_queue::*, testing};

fn time(millis: u64) -> BootTime {
    BootTime {
        boot_id: "boot".into(),
        ms: millis,
    }
}

fn setup() -> Result<(tempfile::TempDir, ControllerStore, Workload, Authority)> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"workers", "kind":"service", "image":"fixture", "egress":"none", "replicas":2,
        "autoscale":{"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":5000,"idle_timeout_ms":10000}}
    }))?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let mut control = store.get_autoscale(workload.id)?.ok_or("missing control")?;
    control.observer = Some(ObserverId::new());
    control.observer_started = Some(time(0));
    store.observe_autoscale(
        workload.generation,
        control,
        None,
        UnixMillis::now(),
        &time(0),
    )?;
    let registered = store.put_autoscale_queue(
        "workers",
        &Mutation {
            request_id: RequestId::new(),
            operation: Operation::Register {
                reporter: ReporterId::new(),
            },
        },
        &time(0),
    )?;
    Ok((
        root,
        store,
        workload,
        registered.authority.ok_or("missing authority")?,
    ))
}

fn bind(store: &mut ControllerStore, workload: &Workload, index: usize) -> Result<Instance> {
    let replica = &workload.replicas[index];
    let revision = store.find_workload_revision(replica.revision)?;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(replica.run_request.as_uuid());
    let spec: InstanceSpec = testing::small_spec(run.name.as_str());
    let instance = store
        .create_instance(
            NewInstance::new(replica.run_request, spec).run(NamedCreation {
                run,
                manifest: capsid_protocol::ContentDigest::read(b"manifest".as_slice())?,
            }),
        )?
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
    store.observe_replica(
        workload.id,
        replica.id,
        &ReplicaState::Pending,
        ReplicaState::Bound {
            instance: instance.id,
        },
        UnixMillis::now(),
    )?;
    Ok(store.find_instance(instance.id)?)
}

fn target(workload: &Workload, instance: &Instance) -> PublicationTarget {
    PublicationTarget {
        revision: workload.revision,
        instance: instance.id,
        attempt: instance.attempt,
    }
}

fn report(authority: &Authority, workers: Vec<Activity>) -> Report {
    Report {
        authority: authority.clone(),
        sequence: 1,
        queued: 0,
        active: workers.iter().map(|worker| u64::from(worker.active)).sum(),
        oldest_waiting_ms: None,
        workers,
    }
}

#[test]
fn test_report_retry_does_not_refresh_and_replacement_fences_old_epoch() -> Result {
    let (root, mut store, workload, authority) = setup()?;
    let mut report = report(&authority, Vec::new());
    let original = store.report_autoscale_queue("workers", &report, &time(1))?;
    let replay = store.report_autoscale_queue("workers", &report, &time(6000))?;
    assert_eq!(original, replay);
    report.queued = 1;
    report.oldest_waiting_ms = Some(0);
    assert!(
        store
            .report_autoscale_queue("workers", &report, &time(6001))
            .is_err()
    );
    let replacement = Mutation {
        request_id: RequestId::new(),
        operation: Operation::Replace {
            expected: authority.clone(),
            reporter: ReporterId::new(),
        },
    };
    let replaced = store.put_autoscale_queue("workers", &replacement, &time(6002))?;
    assert_ne!(replaced.authority, Some(authority));
    report.sequence = 2;
    assert!(
        store
            .report_autoscale_queue("workers", &report, &time(6003))
            .is_err()
    );
    drop(store);
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    assert_eq!(
        store.put_autoscale_queue("workers", &replacement, &time(6004))?,
        replaced
    );
    assert_eq!(store.find_workload("workers")?.id, workload.id);
    Ok(())
}

#[test]
fn test_acknowledged_lower_ordinal_retires_without_stopping_busy_sibling() -> Result {
    let (root, mut store, workload, authority) = setup()?;
    let idle = bind(&mut store, &workload, 0)?;
    let busy = bind(&mut store, &workload, 1)?;
    let workload = store.find_workload("workers")?;
    let mut report = report(
        &authority,
        vec![
            Activity {
                target: target(&workload, &idle),
                active: 0,
            },
            Activity {
                target: target(&workload, &busy),
                active: 1,
            },
        ],
    );
    let state = store.report_autoscale_queue("workers", &report, &time(1))?;
    let mut control = store.get_autoscale(workload.id)?.ok_or("missing control")?;
    control.demand = Some(Demand::Queue(
        state.observation.ok_or("missing observation")?,
    ));
    assert!(
        store
            .observe_autoscale(
                workload.generation,
                control.clone(),
                Some(1),
                UnixMillis::now(),
                &time(2)
            )
            .is_err()
    );
    store.begin_queue_retirement(&control, &workload, &target(&workload, &idle), &time(2))?;
    let retirement = store
        .autoscale_queue(workload.id)?
        .retirement
        .ok_or("missing retirement")?;
    let mut wrong = target(&workload, &idle);
    wrong.attempt = AttemptId::new();
    let mut ack = Mutation {
        request_id: RequestId::new(),
        operation: Operation::AcknowledgeIdle {
            authority: authority.clone(),
            retirement: retirement.id,
            target: wrong,
        },
    };
    assert!(
        store
            .put_autoscale_queue("workers", &ack, &time(3))
            .is_err()
    );
    ack.operation = Operation::AcknowledgeIdle {
        authority,
        retirement: retirement.id,
        target: target(&workload, &idle),
    };
    store.put_autoscale_queue("workers", &ack, &time(3))?;
    report.sequence += 1;
    report.workers[0].active = 1;
    report.active = 2;
    assert!(
        store
            .report_autoscale_queue("workers", &report, &time(4))
            .is_err()
    );
    drop(store);
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    assert_eq!(
        store
            .autoscale_queue(workload.id)?
            .retirement
            .ok_or("missing retirement")?
            .id,
        retirement.id
    );
    store.observe_autoscale(
        workload.generation,
        control,
        Some(1),
        UnixMillis::now(),
        &time(5),
    )?;
    let selected = store.find_workload("workers")?;
    assert_eq!(selected.desired_replicas, 1);
    assert!(matches!(
        selected.replicas[0].state,
        ReplicaState::Retiring { .. }
    ));
    assert_eq!(
        selected.replicas[1].state,
        ReplicaState::Bound { instance: busy.id }
    );
    assert_eq!(store.find_instance(busy.id)?.desired, DesiredState::Running);
    Ok(())
}

#[test]
fn test_timeout_and_pause_preserve_worker_until_fenced_cancellation() -> Result {
    let (_root, mut store, workload, authority) = setup()?;
    let instance = bind(&mut store, &workload, 0)?;
    let workload = store.find_workload("workers")?;
    let control = store.get_autoscale(workload.id)?.ok_or("missing control")?;
    store.begin_queue_retirement(&control, &workload, &target(&workload, &instance), &time(1))?;
    let state = store.reconcile_queue_retirement(&workload, Some(&control), &time(10001))?;
    let retirement = state.retirement.ok_or("missing retirement")?;
    assert!(matches!(retirement.phase, Phase::Cancelling { .. }));
    assert_eq!(
        store.find_instance(instance.id)?.desired,
        DesiredState::Running
    );
    let idle = Mutation {
        request_id: RequestId::new(),
        operation: Operation::AcknowledgeIdle {
            authority: authority.clone(),
            retirement: retirement.id,
            target: retirement.target.clone(),
        },
    };
    assert!(
        store
            .put_autoscale_queue("workers", &idle, &time(10002))
            .is_err()
    );
    store.put_autoscale(
        "workers",
        &capsid_model::autoscale::Mutation {
            request_id: RequestId::new(),
            action: Action::Pause,
        },
    )?;
    let replace = Mutation {
        request_id: RequestId::new(),
        operation: Operation::Replace {
            expected: authority.clone(),
            reporter: ReporterId::new(),
        },
    };
    assert!(
        store
            .put_autoscale_queue("workers", &replace, &time(10003))
            .is_err()
    );
    let cancel = Mutation {
        request_id: RequestId::new(),
        operation: Operation::AcknowledgeCancellation {
            authority,
            retirement: retirement.id,
            target: retirement.target,
        },
    };
    store.put_autoscale_queue("workers", &cancel, &time(10004))?;
    store.put_autoscale_queue("workers", &replace, &time(10005))?;
    assert_eq!(store.find_workload("workers")?.desired_replicas, 2);
    Ok(())
}

#[test]
fn test_report_rejects_inconsistent_counts_duplicate_workers_and_stale_attempts() -> Result {
    let (_root, mut store, workload, authority) = setup()?;
    let instance = bind(&mut store, &workload, 0)?;
    let valid = report(
        &authority,
        vec![Activity {
            target: target(&workload, &instance),
            active: 0,
        }],
    );
    let mut cases = Vec::new();
    let mut invalid = valid.clone();
    invalid.sequence = 0;
    cases.push(invalid);
    let mut invalid = valid.clone();
    invalid.active = 1;
    cases.push(invalid);
    let mut invalid = valid.clone();
    invalid.queued = 1;
    cases.push(invalid);
    let mut invalid = valid.clone();
    invalid.oldest_waiting_ms = Some(1);
    cases.push(invalid);
    let mut invalid = valid.clone();
    invalid.workers.push(invalid.workers[0].clone());
    cases.push(invalid);
    let mut invalid = valid.clone();
    invalid.workers[0].active = 2;
    invalid.active = 2;
    cases.push(invalid);
    let mut invalid = valid.clone();
    invalid.workers[0].target.attempt = AttemptId::new();
    cases.push(invalid);
    for (index, invalid) in cases.iter().enumerate() {
        assert!(
            store
                .report_autoscale_queue("workers", invalid, &time(1))
                .is_err(),
            "accepted invalid report {index}"
        );
        assert!(store.autoscale_queue(workload.id)?.observation.is_none());
    }
    store.report_autoscale_queue("workers", &valid, &time(1))?;
    Ok(())
}

#[test]
fn test_queue_mutation_receipt_cannot_take_over_a_reused_workload_name() -> Result {
    let (_root, mut store, workload, authority) = setup()?;
    let replacement = Mutation {
        request_id: RequestId::new(),
        operation: Operation::Replace {
            expected: authority,
            reporter: ReporterId::new(),
        },
    };
    let accepted = store.put_autoscale_queue("workers", &replacement, &time(1))?;
    let mut specification: Spec = serde_json::from_value(serde_json::json!({
        "name":"workers", "kind":"service", "image":"fixture", "egress":"none", "replicas":2,
        "autoscale":{"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":5000,"idle_timeout_ms":10000}}
    }))?;
    let removed = store.remove_workload(
        "workers",
        RequestId::new(),
        false,
        UnixMillis::now(),
        &testing::boot(),
    )?;
    for replica in &removed.replicas {
        store.observe_replica(
            workload.id,
            replica.id,
            &replica.state,
            ReplicaState::Removed,
            UnixMillis::now(),
        )?;
    }
    store.finish_workload_removal(workload.id, UnixMillis::now())?;
    specification.replicas = 1;
    let next = store.deploy_workload(
        RequestId::new(),
        Valid::create(specification)?,
        UnixMillis::now(),
    )?;
    assert_ne!(next.id, workload.id);
    assert_eq!(
        store.put_autoscale_queue("workers", &replacement, &time(2))?,
        accepted
    );
    assert!(store.autoscale_queue(next.id)?.authority.is_none());
    let conflicting = Mutation {
        operation: Operation::Register {
            reporter: ReporterId::new(),
        },
        ..replacement
    };
    assert!(
        store
            .put_autoscale_queue("workers", &conflicting, &time(3))
            .is_err()
    );
    Ok(())
}

#[test]
fn test_policy_removal_retains_cancellation_and_accepts_original_reporter_ack() -> Result {
    let (_root, mut store, workload, authority) = setup()?;
    let instance = bind(&mut store, &workload, 0)?;
    let workload = store.find_workload("workers")?;
    let control = store.get_autoscale(workload.id)?.ok_or("missing policy")?;
    store.begin_queue_retirement(&control, &workload, &target(&workload, &instance), &time(1))?;
    let specification = Spec {
        failover: workload.failover,
        template: store.find_workload_revision(workload.revision)?.spec,
        replicas: 2,
        autoscale: None,
        disruption: None,
    };
    store.deploy_workload(
        RequestId::new(),
        Valid::create(specification)?,
        UnixMillis::now(),
    )?;
    assert!(store.get_autoscale(workload.id)?.is_none());
    store.reconcile_queue_retirements(&time(2))?;
    let retirement = store
        .autoscale_queue(workload.id)?
        .retirement
        .ok_or("missing retained cancellation")?;
    assert!(matches!(retirement.phase, Phase::Cancelling { .. }));
    assert_eq!(
        store.find_instance(instance.id)?.desired,
        DesiredState::Running
    );
    let acknowledgement = Mutation {
        request_id: RequestId::new(),
        operation: Operation::AcknowledgeCancellation {
            authority,
            retirement: retirement.id,
            target: retirement.target,
        },
    };
    let resolved = store.put_autoscale_queue("workers", &acknowledgement, &time(3))?;
    assert_eq!(
        resolved.retirement.ok_or("missing retirement")?.phase,
        Phase::Cancelled
    );
    assert_eq!(store.find_workload("workers")?.desired_replicas, 2);
    Ok(())
}
