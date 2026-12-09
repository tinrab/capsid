use std::slice;

use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    Instance, InstanceSpec, Name, NamedCreation, ObservedState, OperationKind, ReporterId,
    RequestId, Valid,
    autoscale::{
        Action, ExecutionLifecycle, Mutation,
        queue::{
            Activity, Authority, Mutation as QueueMutation, Operation, Phase, Report, Retirement,
        },
    },
    publication::PublicationTarget,
    time::{BootTime, UnixMillis},
    workload::{Spec, State},
};
use capsid_store::{ControllerStore, NewInstance};

use crate::{autoscale::Controller, controller::queue_lifecycle};

fn time(millis: u64) -> BootTime {
    BootTime {
        boot_id: "boot".into(),
        ms: millis,
    }
}

fn setup(replicas: u16) -> Result<(tempfile::TempDir, ControllerStore, Controller, Authority)> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"workers", "kind":"service", "image":"fixture", "egress":"none", "replicas":replicas,
        "autoscale":{"min_replicas":0,"max_replicas":2,"scale_up_window_ms":1000,"scale_down_window_ms":2000,"cooldown_ms":1000,
            "source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":3000,"idle_timeout_ms":10000}}
    }))?;
    store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let runtime = Controller::new();
    observe(&runtime, &StateRoot::new(root.path()), &mut store, 0)?;
    let authority = register(&mut store, None, 0)?;
    Ok((root, store, runtime, authority))
}

fn register(
    store: &mut ControllerStore,
    expected: Option<Authority>,
    millis: u64,
) -> Result<Authority> {
    let reporter = ReporterId::new();
    let operation = match expected {
        Some(expected) => Operation::Replace { expected, reporter },
        None => Operation::Register { reporter },
    };
    Ok(store
        .put_autoscale_queue(
            "workers",
            &QueueMutation {
                request_id: RequestId::new(),
                operation,
            },
            &time(millis),
        )?
        .authority
        .ok_or("missing reporter authority")?)
}

fn observe(
    runtime: &Controller,
    root: &StateRoot,
    store: &mut ControllerStore,
    millis: u64,
) -> Result {
    let workload = store.find_workload("workers")?;
    let control = store.get_autoscale(workload.id)?.ok_or("missing policy")?;
    runtime.scale(root, store, control, UnixMillis::now(), &time(millis))?;
    Ok(())
}

fn report(authority: &Authority, sequence: u64, queued: u64, workers: &[Activity]) -> Report {
    Report {
        authority: authority.clone(),
        sequence,
        queued,
        active: workers.iter().map(|worker| u64::from(worker.active)).sum(),
        oldest_waiting_ms: (queued != 0).then_some(1),
        workers: workers.to_vec(),
    }
}

fn submit(store: &mut ControllerStore, value: &Report, millis: u64) -> Result {
    store.report_autoscale_queue("workers", value, &time(millis))?;
    Ok(())
}

fn lifecycle(store: &ControllerStore) -> Result<ExecutionLifecycle> {
    let workload = store.find_workload("workers")?;
    Ok(queue_lifecycle(
        &store.get_autoscale(workload.id)?.ok_or("missing policy")?,
        &store.autoscale_queue(workload.id)?,
        &workload,
        &store.list_workload_instances(workload.id)?,
    ))
}

#[test]
fn test_zero_activation_requires_fresh_reports_and_replays_one_durable_launch() -> Result {
    let (root, mut store, runtime, authority) = setup(0)?;
    assert_eq!(lifecycle(&store)?, ExecutionLifecycle::Asleep);
    let old = report(&authority, 1, 2, &[]);
    submit(&mut store, &old, 10)?;
    observe(&runtime, &StateRoot::new(root.path()), &mut store, 10)?;
    submit(&mut store, &old, 1010)?;
    observe(&runtime, &StateRoot::new(root.path()), &mut store, 1010)?;
    assert_eq!(store.find_workload("workers")?.desired_replicas, 0);
    submit(&mut store, &report(&authority, 2, 2, &[]), 1011)?;
    observe(&runtime, &StateRoot::new(root.path()), &mut store, 1011)?;
    let accepted = store.find_workload("workers")?;
    let launch = accepted.replicas[0].run_request;
    assert_eq!(accepted.desired_replicas, 1);
    assert!(matches!(
        lifecycle(&store)?,
        ExecutionLifecycle::Waking { .. }
    ));
    let decision = store
        .get_autoscale(accepted.id)?
        .ok_or("missing policy")?
        .last_decision
        .ok_or("missing activation")?;
    assert_eq!(decision.previous_replicas, 0);
    assert_eq!(decision.desired_replicas, 1);
    assert_eq!(
        store
            .get_workload_selection(decision.request_id)?
            .ok_or("missing receipt")?
            .revision,
        accepted.revision
    );
    drop(store);
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let restarted = Controller::new();
    for sequence in 3..=5 {
        let millis = sequence * 1000;
        observe(&restarted, &StateRoot::new(root.path()), &mut store, millis)?;
        submit(&mut store, &report(&authority, sequence, 10, &[]), millis)?;
        observe(&restarted, &StateRoot::new(root.path()), &mut store, millis)?;
        let current = store.find_workload("workers")?;
        assert_eq!(current.desired_replicas, 1);
        assert_eq!(current.replicas.len(), 1);
        assert_eq!(current.replicas[0].run_request, launch);
        assert!(store.get_creation(launch)?.is_none());
    }
    assert_eq!(
        store
            .get_autoscale(accepted.id)?
            .ok_or("missing policy")?
            .last_decision
            .ok_or("missing activation")?
            .request_id,
        decision.request_id
    );
    Ok(())
}

fn bind(store: &mut ControllerStore) -> Result<(Instance, Activity)> {
    let workload = store.find_workload("workers")?;
    let replica = &workload.replicas[0];
    let revision = store.find_workload_revision(replica.revision)?;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(replica.run_request.as_uuid());
    let resolved: InstanceSpec = capsid_store::testing::small_spec(run.name.as_str());
    let instance = store
        .create_instance(
            NewInstance::new(replica.run_request, resolved).run(NamedCreation {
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
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
        UnixMillis::now(),
    )?;
    let worker = Activity {
        target: PublicationTarget {
            revision: revision.id,
            instance: instance.id,
            attempt: instance.attempt,
        },
        active: 0,
    };
    Ok((instance, worker))
}

fn acknowledge(
    store: &mut ControllerStore,
    retirement: &Retirement,
    idle: bool,
    millis: u64,
) -> Result {
    let operation = if idle {
        Operation::AcknowledgeIdle {
            authority: retirement.authority.clone(),
            retirement: retirement.id,
            target: retirement.target.clone(),
        }
    } else {
        Operation::AcknowledgeCancellation {
            authority: retirement.authority.clone(),
            retirement: retirement.id,
            target: retirement.target.clone(),
        }
    };
    store.put_autoscale_queue(
        "workers",
        &QueueMutation {
            request_id: RequestId::new(),
            operation,
        },
        &time(millis),
    )?;
    Ok(())
}

#[test]
fn test_final_retirement_cancels_for_demand_and_activation_waits_for_cleanup() -> Result {
    let (root, mut store, runtime, authority) = setup(1)?;
    let (instance, worker) = bind(&mut store)?;
    for (sequence, millis) in [(1, 10), (2, 2011)] {
        submit(
            &mut store,
            &report(&authority, sequence, 0, slice::from_ref(&worker)),
            millis,
        )?;
        observe(&runtime, &StateRoot::new(root.path()), &mut store, millis)?;
    }
    let retiring = store
        .autoscale_queue(store.find_workload("workers")?.id)?
        .retirement
        .ok_or("missing retirement")?;
    assert_eq!(lifecycle(&store)?, ExecutionLifecycle::Quiescing);
    submit(
        &mut store,
        &report(&authority, 3, 1, slice::from_ref(&worker)),
        2012,
    )?;
    observe(&runtime, &StateRoot::new(root.path()), &mut store, 2012)?;
    assert_eq!(lifecycle(&store)?, ExecutionLifecycle::Cancelling);
    acknowledge(&mut store, &retiring, false, 2013)?;
    for (sequence, millis) in [(4, 3000), (5, 5001)] {
        submit(
            &mut store,
            &report(&authority, sequence, 0, slice::from_ref(&worker)),
            millis,
        )?;
        observe(&runtime, &StateRoot::new(root.path()), &mut store, millis)?;
    }
    let retiring = store
        .autoscale_queue(store.find_workload("workers")?.id)?
        .retirement
        .ok_or("missing retirement")?;
    acknowledge(&mut store, &retiring, true, 5002)?;
    submit(
        &mut store,
        &report(&authority, 6, 0, slice::from_ref(&worker)),
        5002,
    )?;
    observe(&runtime, &StateRoot::new(root.path()), &mut store, 5002)?;
    let workload = store.find_workload("workers")?;
    assert_eq!(workload.desired_replicas, 0);
    assert_eq!(lifecycle(&store)?, ExecutionLifecycle::Retiring);
    submit(&mut store, &report(&authority, 7, 1, &[]), 5003)?;
    observe(&runtime, &StateRoot::new(root.path()), &mut store, 5003)?;
    assert_eq!(store.find_workload("workers")?.desired_replicas, 0);
    assert!(matches!(
        store
            .autoscale_queue(workload.id)?
            .retirement
            .ok_or("missing retirement")?
            .phase,
        Phase::Retiring { .. }
    ));
    store.service_request(instance.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.service_request(instance.id, RequestId::new(), OperationKind::Remove)?;
    store.observe_instance(instance.id, instance.attempt, ObservedState::Removed)?;
    assert_eq!(lifecycle(&store)?, ExecutionLifecycle::Retiring);
    let current = store.find_workload("workers")?;
    for replica in current.replicas {
        store.observe_replica(
            workload.id,
            replica.id,
            &replica.state,
            State::Removed,
            UnixMillis::now(),
        )?;
    }
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    store.reconcile_queue_retirements(&time(5004))?;
    assert_eq!(lifecycle(&store)?, ExecutionLifecycle::Asleep);
    for (sequence, millis) in [(8, 6004), (9, 7005)] {
        submit(&mut store, &report(&authority, sequence, 1, &[]), millis)?;
        observe(&runtime, &StateRoot::new(root.path()), &mut store, millis)?;
    }
    assert_eq!(store.find_workload("workers")?.desired_replicas, 1);
    assert!(matches!(
        lifecycle(&store)?,
        ExecutionLifecycle::Waking { .. }
    ));
    assert!(acknowledge(&mut store, &retiring, true, 7006).is_err());
    Ok(())
}

#[test]
fn test_manual_zero_requires_resume_and_new_reporter_before_activation() -> Result {
    let (root, mut store, runtime, authority) = setup(0)?;
    submit(&mut store, &report(&authority, 1, 1, &[]), 1)?;
    store.scale_workload("workers", RequestId::new(), 0, UnixMillis::now())?;
    assert_eq!(lifecycle(&store)?, ExecutionLifecycle::Paused);
    assert!(submit(&mut store, &report(&authority, 2, 1, &[]), 2000).is_err());
    observe(&runtime, &StateRoot::new(root.path()), &mut store, 2000)?;
    assert_eq!(store.find_workload("workers")?.desired_replicas, 0);
    store.put_autoscale(
        "workers",
        &Mutation {
            request_id: RequestId::new(),
            action: Action::Resume,
        },
    )?;
    observe(&runtime, &StateRoot::new(root.path()), &mut store, 2001)?;
    assert!(submit(&mut store, &report(&authority, 2, 1, &[]), 2002).is_err());
    let authority = register(&mut store, Some(authority), 2002)?;
    for (sequence, millis) in [(1, 2003), (2, 3004)] {
        submit(&mut store, &report(&authority, sequence, 1, &[]), millis)?;
        observe(&runtime, &StateRoot::new(root.path()), &mut store, millis)?;
    }
    assert_eq!(store.find_workload("workers")?.desired_replicas, 1);
    Ok(())
}

#[test]
fn test_empty_replica_set_cannot_hide_an_owned_historical_vmm() -> Result {
    let (root, mut store, runtime, authority) = setup(1)?;
    let (instance, _) = bind(&mut store)?;
    let stopped = store.scale_workload("workers", RequestId::new(), 0, UnixMillis::now())?;
    for replica in stopped.replicas {
        store.observe_replica(
            stopped.id,
            replica.id,
            &replica.state,
            State::Removed,
            UnixMillis::now(),
        )?;
    }
    store.reconcile_workload(stopped.id, UnixMillis::now())?;
    store.put_autoscale(
        "workers",
        &Mutation {
            request_id: RequestId::new(),
            action: Action::Resume,
        },
    )?;
    observe(&runtime, &StateRoot::new(root.path()), &mut store, 1)?;
    let authority = register(&mut store, Some(authority), 1)?;
    for (sequence, millis) in [(1, 10), (2, 1011)] {
        submit(&mut store, &report(&authority, sequence, 1, &[]), millis)?;
        observe(&runtime, &StateRoot::new(root.path()), &mut store, millis)?;
    }
    assert!(store.find_workload("workers")?.replicas.is_empty());
    assert_eq!(store.find_workload("workers")?.desired_replicas, 0);
    assert_eq!(lifecycle(&store)?, ExecutionLifecycle::Retiring);
    store.service_request(instance.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.service_request(instance.id, RequestId::new(), OperationKind::Remove)?;
    store.observe_instance(instance.id, instance.attempt, ObservedState::Removed)?;
    for (sequence, millis) in [(3, 1012), (4, 2013)] {
        submit(&mut store, &report(&authority, sequence, 1, &[]), millis)?;
        observe(&runtime, &StateRoot::new(root.path()), &mut store, millis)?;
    }
    assert_eq!(store.find_workload("workers")?.desired_replicas, 1);
    Ok(())
}
