mod zero;

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    Name, ObservedState, ProcessIdentity, Valid, WorkloadId, autoscale::Policy, time::UnixMillis,
};
use capsid_store::NewInstance;

use super::*;

fn time(millis: u64) -> BootTime {
    BootTime {
        boot_id: "boot".into(),
        ms: millis,
    }
}

fn sample(millis: u64, connections: u64, replicas: u16) -> ConnectionDemand {
    ConnectionDemand {
        publisher: ProcessIdentity {
            pid: 1,
            start_ticks: 1,
        },
        route_generation: 1,
        collected_at: time(millis),
        serving_connections: connections,
        draining_connections: 0,
        ready_replicas: replicas,
        targets: Vec::new(),
    }
}

fn control() -> Control {
    Control {
        workload: WorkloadId::new(),
        generation: 1,
        policy: Policy::default(),
        mode: Mode::Active,
        demand: None,
        window: None,
        cooldown_until: None,
        last_decision: None,
        progress: Progress::Balanced,
        observer: None,
        observer_started: None,
    }
}

#[test]
fn test_upscale_requires_fresh_sustained_samples_and_respects_bound() {
    let mut control = control();
    assert_eq!(evaluate(&mut control, 1, sample(0, 9, 1), &time(0)), None);
    assert_eq!(
        evaluate(&mut control, 1, sample(0, 9, 1), &time(10_000)),
        None
    );
    assert_eq!(
        evaluate(&mut control, 1, sample(2_500, 9, 1), &time(2_500)),
        None
    );
    assert_eq!(
        evaluate(&mut control, 1, sample(5_000, 9, 1), &time(5_000)),
        Some(2)
    );
    assert_eq!(
        evaluate(&mut control, 2, sample(6_000, 100, 2), &time(6_000)),
        None
    );
    assert_eq!(
        control.progress,
        Progress::AtLimit {
            direction: Direction::Up
        }
    );
}

#[test]
fn test_downscale_requires_longer_window_and_cooldown() {
    let mut control = control();
    control.cooldown_until = Some(time(10_000));
    assert_eq!(
        evaluate(&mut control, 2, sample(9_000, 0, 2), &time(9_000)),
        None
    );
    assert_eq!(control.progress, Progress::Cooldown);
    for millis in (10_000..70_000).step_by(1_000) {
        assert_eq!(
            evaluate(&mut control, 2, sample(millis, 0, 2), &time(millis)),
            None
        );
    }
    assert_eq!(
        evaluate(&mut control, 2, sample(70_000, 0, 2), &time(70_000)),
        Some(1)
    );
}

#[test]
fn test_route_owner_change_and_sample_gap_reset_observation_window() {
    let mut control = control();
    let _ = evaluate(&mut control, 1, sample(0, 9, 1), &time(0));
    let mut changed = sample(4_000, 9, 1);
    changed.publisher.start_ticks = 2;
    assert_eq!(
        evaluate(&mut control, 1, changed.clone(), &time(4_000)),
        None
    );
    assert_eq!(
        control.window.as_ref().map(|window| window.since.ms),
        Some(4_000)
    );
    changed.collected_at = time(10_000);
    assert_eq!(evaluate(&mut control, 1, changed, &time(10_000)), None);
    assert_eq!(
        control.window.as_ref().map(|window| window.since.ms),
        Some(10_000)
    );
}

#[test]
fn test_queue_requires_complete_fresh_reports_after_restart_and_keeps_unordered_worker_window()
-> Result {
    use capsid_model::{
        InstanceSpec, NamedCreation, ReporterId, RequestId,
        autoscale::queue::{Activity, Mutation, Operation, Phase, Report},
        workload::Spec,
    };

    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let specification: Spec = serde_json::from_value(serde_json::json!({
        "name":"workers","kind":"service","image":"fixture","egress":"none","replicas":2,
        "autoscale":{"scale_up_window_ms":1000,"scale_down_window_ms":4000,"cooldown_ms":1000,
            "source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":2000,"idle_timeout_ms":10000}}
    }))?;
    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(specification)?,
        UnixMillis::now(),
    )?;
    let mut workers = Vec::new();
    for replica in &workload.replicas {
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
        workers.push(Activity {
            target: PublicationTarget {
                revision: replica.revision,
                instance: instance.id,
                attempt: instance.attempt,
            },
            active: 0,
        });
    }
    let observe = |runtime: &Controller, store: &mut ControllerStore, millis| -> Result {
        let control = store.get_autoscale(workload.id)?.ok_or("missing policy")?;
        runtime.scale(
            &StateRoot::new(root.path()),
            store,
            control,
            UnixMillis::now(),
            &time(millis),
        )?;
        Ok(())
    };
    let runtime = Controller::new();
    observe(&runtime, &mut store, 0)?;
    let authority = store
        .put_autoscale_queue(
            "workers",
            &Mutation {
                request_id: RequestId::new(),
                operation: Operation::Register {
                    reporter: ReporterId::new(),
                },
            },
            &time(0),
        )?
        .authority
        .ok_or("missing reporter")?;
    let mut report = Report {
        authority,
        sequence: 1,
        queued: 0,
        active: 0,
        oldest_waiting_ms: None,
        workers: workers[..1].to_vec(),
    };
    store.report_autoscale_queue("workers", &report, &time(1))?;
    observe(&runtime, &mut store, 1)?;
    assert!(matches!(
        store
            .get_autoscale(workload.id)?
            .ok_or("missing policy")?
            .progress,
        Progress::Blocked { .. }
    ));
    report.sequence += 1;
    report.workers = workers;
    store.report_autoscale_queue("workers", &report, &time(10))?;
    observe(&runtime, &mut store, 10)?;
    observe(&runtime, &mut store, 3000)?;
    assert!(matches!(
        store
            .get_autoscale(workload.id)?
            .ok_or("missing policy")?
            .progress,
        Progress::Blocked { .. }
    ));
    report.sequence += 1;
    store.report_autoscale_queue("workers", &report, &time(3000))?;
    observe(&runtime, &mut store, 3000)?;
    let restarted = Controller::new();
    observe(&restarted, &mut store, 4000)?;
    assert!(matches!(
        store
            .get_autoscale(workload.id)?
            .ok_or("missing policy")?
            .progress,
        Progress::Blocked { .. }
    ));
    store.report_autoscale_queue("workers", &report, &time(4001))?;
    observe(&restarted, &mut store, 4001)?;
    assert!(matches!(
        store
            .get_autoscale(workload.id)?
            .ok_or("missing policy")?
            .progress,
        Progress::Blocked { .. }
    ));
    for millis in (5000..=9000).step_by(1000) {
        report.sequence += 1;
        report.workers.reverse();
        store.report_autoscale_queue("workers", &report, &time(millis))?;
        observe(&restarted, &mut store, millis)?;
        assert_eq!(store.find_workload("workers")?.desired_replicas, 2);
    }
    assert!(matches!(
        store
            .autoscale_queue(workload.id)?
            .retirement
            .ok_or("missing retirement")?
            .phase,
        Phase::Quiescing { .. }
    ));
    Ok(())
}
