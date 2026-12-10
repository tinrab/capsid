mod zero;

use std::{collections::BTreeMap, process};

use capsid_authority::Authority;
use capsid_core::{files, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    Instance, InstanceSpec, Name, NamedCreation, ObservedState, RequestId, Valid,
    autoscale::Direction,
    load::{Reporter, Usage},
    publication::PublicationTarget,
    time::UnixMillis,
    versions,
    workload::{Replica, Spec, State},
};
use capsid_publication::{ConnectionMetrics, Snapshot};
use capsid_store::testing::{self, new_instance};

use super::*;

fn time(millis: u64) -> UnixMillis {
    UnixMillis::from_ms(millis)
}

fn bind(store: &mut ControllerStore, workload: &Workload, replica: &Replica) -> Result<Instance> {
    let revision = store.find_workload_revision(replica.revision)?;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(replica.run_request.as_uuid());
    let resolved: InstanceSpec = testing::small_spec(run.name.as_str());
    let instance = store
        .create_instance(
            new_instance(replica.run_request, resolved).run(NamedCreation {
                run,
                manifest: capsid_protocol::ContentDigest::read(b"manifest".as_slice())?,
            }),
        )?
        .instance;
    let running = ObservedState::Running {
        application_ready: true,
        readiness: None,
        sidecars: Vec::new(),
    };
    store.observe_instance(instance.id, instance.attempt, running)?;
    let bound = State::Bound {
        instance: instance.id,
    };
    store.observe_replica(
        workload.id,
        replica.id,
        &State::Pending,
        bound,
        UnixMillis::now(),
    )?;
    Ok(instance)
}

// Plays the publisher of a service that holds `waiting` requests.
fn publish(state: &StateRoot, id: WorkloadId, policy: u64, waiting: u32, millis: u64) -> Result {
    let directory = state.publisher(id);
    files::private_directory(&directory)?;
    let snapshot = Snapshot {
        http: None,
        metrics: Some(ConnectionMetrics {
            schema_version: versions::STATE_RECORD,
            collected_at: time(millis),
        }),
        schema_version: versions::STATE_RECORD,
        workload: id,
        host_boot_id: capsid_host::boot_id()?,
        process: capsid_host::process_identity(process::id())?,
        generation: 1,
        bound: true,
        targets: Vec::new(),
        admission: policy,
        waiting,
        connections: BTreeMap::new(),
        error: None,
    };
    Ok(capsid_host::atomic_json(&directory.status(), &snapshot)?)
}

#[test]
fn test_a_waiting_request_wakes_a_service_at_once_and_only_once() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"api","kind":"service","image":"fixture","replicas":0,
        "http":{},"published_ports":["8080:80"],"egress":"none",
        "autoscale":{"min_replicas":0,"max_replicas":2,"scale_up_window_ms":60000,
            "source":{"kind":"http","concurrency_per_replica":1}}
    }))?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let mut runtime = Controller::new();
    let mut scale = |store: &mut ControllerStore, millis| -> Result<Status> {
        let control = store.get_autoscale(workload.id)?.ok_or("missing policy")?;
        runtime.scale(&state, store, &control, time(millis), zero::instant(millis))?;
        let status = store.commits().loads().status(workload.id);
        Ok(status.ok_or("missing status")?)
    };
    assert_eq!(scale(&mut store, 10)?.missing, [Reporter::Publisher]);

    publish(&state, workload.id, 1, 0, 1000)?;
    assert_eq!(scale(&mut store, 1000)?.progress, Progress::Balanced);
    publish(&state, workload.id, 1, 1, 2000)?;
    assert_eq!(scale(&mut store, 2000)?.progress, Progress::Scaling);
    let woken = store.find_workload("api")?;
    assert_eq!(woken.desired_replicas, 1);
    for millis in [3000, 4000] {
        publish(&state, workload.id, 1, 1, millis)?;
        assert_eq!(scale(&mut store, millis)?.progress, Progress::Balanced);
    }
    assert_eq!(store.find_workload("api")?.replicas, woken.replicas);
    // A publisher that stopped counting is missed soon after.
    assert_eq!(scale(&mut store, 9000)?.missing, [Reporter::Publisher]);
    Ok(())
}

#[test]
fn test_an_update_lets_the_count_rise_but_not_fall_and_canaries_hold_both() -> Result {
    let mut store = testing::store()?;
    let deploy = |store: &mut ControllerStore, argv: &str, canary: u16| -> Result<Workload> {
        let spec: Spec = serde_json::from_value(serde_json::json!({
            "name":"web","kind":"service","image":"fixture","egress":"none","replicas":2,
            "argv":[argv],"update":{"canary":canary}
        }))?;
        Ok(store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?)
    };
    let holds = |store: &ControllerStore, target| -> Result<Option<String>> {
        let workload = store.find_workload("web")?;
        Ok(Service::read(store, &workload)?.holds(&workload, target))
    };
    let first = deploy(&mut store, "one", 0)?;
    assert_eq!(holds(&store, 1)?, None);
    for replica in &first.replicas {
        bind(&mut store, &first, replica)?;
    }

    deploy(&mut store, "two", 0)?;
    assert_eq!(holds(&store, 3)?, None);
    assert!(holds(&store, 1)?.is_some_and(|reason| reason.contains("during an update")));

    let mut store = testing::store()?;
    let first = deploy(&mut store, "one", 1)?;
    for replica in &first.replicas {
        bind(&mut store, &first, replica)?;
    }

    deploy(&mut store, "two", 1)?;
    assert!(holds(&store, 3)?.is_some_and(|reason| reason.contains("canaries")));
    Ok(())
}

#[test]
fn test_queue_requires_complete_fresh_reports_after_restart_and_keeps_unordered_worker_window()
-> Result {
    use capsid_model::{
        ReporterId,
        autoscale::queue::{Activity, Mutation, Operation, Phase, Report},
    };

    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let specification: Spec = serde_json::from_value(serde_json::json!({
        "name":"workers","kind":"service","image":"fixture","egress":"none","replicas":2,
        "autoscale":{"scale_up_window_ms":1000,"scale_down_window_ms":4000,
            "source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":2000,"idle_timeout_ms":10000}}
    }))?;
    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(specification)?,
        UnixMillis::now(),
    )?;
    let mut workers = Vec::new();
    for replica in &workload.replicas {
        let instance = bind(&mut store, &workload, replica)?;
        workers.push(Activity {
            target: PublicationTarget {
                revision: replica.revision,
                instance: instance.id,
                attempt: instance.attempt,
            },
            active: 0,
        });
    }
    let observe =
        |runtime: &mut Controller, store: &mut ControllerStore, millis| -> Result<Progress> {
            let control = store.get_autoscale(workload.id)?.ok_or("missing policy")?;
            runtime.scale(&state, store, &control, time(millis), zero::instant(millis))?;
            let status = store.commits().loads().status(workload.id);
            Ok(status.ok_or("missing status")?.progress)
        };
    let mut runtime = Controller::new();
    let authority = store
        .put_autoscale_queue(
            "workers",
            &Mutation {
                request_id: RequestId::new(),
                operation: Operation::Register {
                    reporter: ReporterId::new(),
                },
            },
            time(0),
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
    store.report_autoscale_queue("workers", &report, time(1))?;
    // One worker is missing from it, so it cannot show that the other is idle.
    assert_eq!(observe(&mut runtime, &mut store, 1)?, Progress::Incomplete);
    report.sequence += 1;
    report.workers = workers;
    store.report_autoscale_queue("workers", &report, time(10))?;
    let observing = Progress::Observing {
        direction: Direction::Down,
    };
    assert_eq!(observe(&mut runtime, &mut store, 10)?, observing);
    assert!(matches!(
        observe(&mut runtime, &mut store, 3000)?,
        Progress::Blocked { .. }
    ));
    report.sequence += 1;
    store.report_autoscale_queue("workers", &report, time(4500))?;
    // The reports stopped for a while, so the window starts again.
    assert_eq!(observe(&mut runtime, &mut store, 4500)?, observing);
    let mut restarted = Controller::new();
    for millis in (5000..=9000).step_by(1000) {
        report.sequence += 1;
        report.workers.reverse();
        store.report_autoscale_queue("workers", &report, time(millis))?;
        observe(&mut restarted, &mut store, millis)?;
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

#[test]
fn test_busy_cpus_add_replicas_and_an_idle_one_does_not_count() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name":"cruncher","kind":"service","image":"fixture","egress":"none",
        "autoscale":{"max_replicas":4,"cpu_percent":50,"scale_up_window_ms":0}
    }))?;
    let mut workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let instance = bind(&mut store, &workload, &workload.replicas[0])?;
    let vcpus = store
        .find_workload_revision(workload.revision)?
        .spec
        .launch
        .resources
        .vcpus;
    let mut runtime = Controller::new();
    let mut scale = |store: &mut ControllerStore, percent: u32, millis| -> Result<Status> {
        let usage = Usage {
            cpu_milli: percent * 10 * u32::from(vcpus),
            memory_mib: 1,
        };
        store.commits().loads().record_usage(
            instance.worker,
            BTreeMap::from([(instance.attempt, usage)]),
            zero::instant(millis),
        );
        let control = store.get_autoscale(workload.id)?.ok_or("missing policy")?;
        runtime.scale(&state, store, &control, time(millis), zero::instant(millis))?;
        let status = store.commits().loads().status(workload.id);
        Ok(status.ok_or("missing status")?)
    };
    let idle = scale(&mut store, 2, 1000)?;
    assert_eq!((idle.target, idle.missing.len()), (Some(0), 0));
    let busy = scale(&mut store, 100, 2000)?;
    assert_eq!((busy.target, busy.progress), (Some(2), Progress::Scaling));
    workload = store.find_workload(workload.id)?;
    assert_eq!(workload.desired_replicas, 2);
    Ok(())
}
