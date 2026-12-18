use std::{collections::BTreeMap, time::Instant};

use capsid_core::{Category, testing::Result, units::MINUTE_MS};
use capsid_model::{
    InstanceSpec, ProjectId, Valid,
    drain::DrainRequest,
    load::Wakes,
    private_network::{Endpoint, NetworkSpec},
    project::Limit,
    workload::{Spec, Workload},
};

use super::{tests::running, *};
use crate::testing::{
    self, new_instance, node,
    sleepers::{self, NOW, captured, checkpoint_of, fall_asleep, observe_running},
};

fn service(store: &mut ControllerStore) -> Result<(Workload, Instance)> {
    sleepers::service(store, spec("one")?)
}

fn spec(argument: &str) -> Result<Spec> {
    Ok(serde_json::from_value(serde_json::json!({
        "name": "db", "kind": "service", "image": "hello", "egress": "none",
        "argv": [argument], "sleep_after_ms": 10 * MINUTE_MS,
        "volumes": {"data": {"size_mib": 64, "path": "/data"}},
    }))?)
}

#[test]
fn test_a_replica_sleeps_and_wakes_in_its_place() -> Result {
    let mut store = testing::store()?;
    let (workload, before) = service(&mut store)?;
    let reports = BTreeMap::from([(before.attempt, None)]);
    let now = Instant::now();
    store.commits().loads().record_busy(&reports, NOW, now);
    store.advance_sleep(NOW.after(10 * MINUTE_MS), now)?;
    let sleeping = store.find_instance(before.id)?;
    assert!(sleeping.asleep(), "{:?}", sleeping.sleep_error);
    let checkpoint = captured(&mut store, checkpoint_of(&sleeping)?)?;
    assert!(checkpoint.idle);
    assert_eq!(checkpoint.replica, None);
    assert!(!store.manually_stopped(&store.find_instance(before.id)?)?);

    // Nothing replaces it while it sleeps.
    store.reconcile_workload(workload.id, NOW)?;
    let current = store.find_workload("db")?;
    assert_eq!(current.replicas.len(), 1);
    assert_eq!(current.replicas[0].state, workload.replicas[0].state);

    store.wake_instance(before.id, NOW)?;
    let waking = store.find_instance(before.id)?;
    assert_ne!(waking.attempt, before.attempt);
    observe_running(&mut store, &waking)?;
    let mut restored = store.find_checkpoint(checkpoint.id)?;
    restored.state = State::Ready;
    store.observe_checkpoint(&restored)?;
    store.advance_sleep(NOW, now)?;
    let awake = store.find_instance(before.id)?;
    assert!(awake.serves_traffic() && awake.sleep.is_none());
    assert_eq!(
        store.find_workload("db")?.replicas[0].state,
        workload.replicas[0].state
    );
    Ok(())
}

#[test]
fn test_a_replica_about_to_be_replaced_stays_awake() -> Result {
    let mut store = testing::store()?;
    let (_, instance) = service(&mut store)?;
    store.deploy_workload(RequestId::new(), Valid::create(spec("two")?)?, NOW)?;
    assert!(matches!(
        store.sleep_instance(instance.id, RequestId::new(), SleepReason::Requested, NOW),
        Err(error) if error.category() == Category::Busy
    ));

    // An idle one waits without an error to show.
    let now = Instant::now();
    let reports = BTreeMap::from([(instance.attempt, None)]);
    store.commits().loads().record_busy(&reports, NOW, now);
    store.advance_sleep(NOW.after(10 * MINUTE_MS), now)?;
    let current = store.find_instance(instance.id)?;
    assert_eq!((current.sleep, current.sleep_error), (None, None));
    Ok(())
}

#[test]
fn test_a_service_that_sleeps_keeps_one_replica() -> Result {
    let mut store = testing::store()?;
    service(&mut store)?;
    assert!(matches!(
        store.scale_workload("db", RequestId::new(), 2, NOW),
        Err(error) if error.category() == Category::Conflict
    ));
    Ok(())
}

#[test]
fn test_an_idle_capture_that_finds_the_sandbox_in_use_leaves_no_error() -> Result {
    let mut store = testing::store()?;
    let instance = running(&mut store, "agent")?;
    let current = store.sleep_instance(instance.id, RequestId::new(), SleepReason::Idle, NOW)?;
    let mut record = store.find_checkpoint(checkpoint_of(&current)?)?;
    record.state = State::Failed {
        error: "in use".to_owned(),
        source_running: true,
        busy: true,
    };
    store.observe_checkpoint(&record)?;
    let now = Instant::now();
    store.advance_sleep(NOW, now)?;
    let current = store.find_instance(instance.id)?;
    assert_eq!((current.sleep, current.sleep_error), (None, None));
    Ok(())
}

#[test]
fn test_a_drain_wakes_what_sleeps_on_its_worker() -> Result {
    let mut store = testing::store()?;
    let (_, replica) = service(&mut store)?;
    let sandbox = running(&mut store, "agent")?;
    for instance in [&replica, &sandbox] {
        fall_asleep(&mut store, instance)?;
    }
    store.advance_sleep(NOW, Instant::now())?;
    assert!(store.find_instance(replica.id)?.asleep());

    let drain = DrainRequest {
        request_id: RequestId::new(),
        timeout_ms: MINUTE_MS,
    };
    store.drain_node(node(), drain, NOW)?;
    store.advance_sleep(NOW, Instant::now())?;
    for before in [replica, sandbox] {
        let waking = store.find_instance(before.id)?;
        assert!(!waking.asleep(), "{:?}", waking.sleep_error);
        assert_ne!(waking.attempt, before.attempt);
        // One that is awake stays so until it has moved.
        assert!(
            store
                .sleep_instance(before.id, RequestId::new(), SleepReason::Requested, NOW)
                .is_err()
        );
    }
    Ok(())
}

#[test]
fn test_a_lost_worker_ends_the_sleeps_on_it() -> Result {
    let mut store = testing::store()?;
    let (_, replica) = service(&mut store)?;
    let sandbox = running(&mut store, "agent")?;
    let mut checkpoints = Vec::new();
    for instance in [&replica, &sandbox] {
        checkpoints.push(checkpoint_of(&fall_asleep(&mut store, instance)?)?);
    }

    store.forget_worker(node(), RequestId::new(), NOW)?;
    for (instance, checkpoint) in [replica, sandbox].iter().zip(checkpoints) {
        let current = store.find_instance(instance.id)?;
        assert_eq!(current.sleep, None);
        assert!(matches!(
            current.observed,
            ObservedState::Failed { reason, .. } if reason == WORKER_LOST
        ));
        assert_eq!(store.find_checkpoint(checkpoint)?.state, State::Deleted);
    }
    Ok(())
}

#[test]
fn test_a_wake_over_the_quota_keeps_the_checkpoint() -> Result {
    let mut store = testing::store()?;
    let memory = u64::from(testing::small_spec("any").resources.memory_mib);
    let limits = vec![(Limit::MemoryMib, Some(memory))];
    let project = testing::limited_project(&mut store, "team", limits)?.id;
    let create = |store: &mut ControllerStore, project: ProjectId, name: &str| {
        store.set_scope(Scope::Project(project));
        let created =
            store.create_instance(new_instance(RequestId::new(), testing::small_spec(name)));
        created.map(|created| created.instance)
    };
    let first = create(&mut store, project, "first")?;
    observe_running(&mut store, &first)?;
    let sleeping = fall_asleep(&mut store, &first)?;
    let checkpoint = checkpoint_of(&sleeping)?;
    let second = create(&mut store, project, "second")?;
    assert!(matches!(
        store.wake_instance(first.id, NOW),
        Err(error) if error.category() == Category::QuotaExceeded
    ));
    assert_eq!(store.find_checkpoint(checkpoint)?.state, State::Ready);
    store.wake_or_explain(&sleeping, NOW)?;
    let refused = store.find_instance(first.id)?;
    assert!(refused.asleep() && refused.sleep_error.is_some());

    store.request_operation(second.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        second.id,
        second.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.wake_or_explain(&refused, NOW)?;
    let waking = store.find_instance(first.id)?;
    assert!(!waking.asleep() && waking.sleep_error.is_none());
    Ok(())
}

#[test]
fn test_a_restore_that_fails_boots_the_sandbox_afresh() -> Result {
    let mut store = testing::store()?;
    let (_, instance) = service(&mut store)?;
    let sleeping = fall_asleep(&mut store, &instance)?;
    store.wake_instance(instance.id, NOW)?;
    let waking = store.find_instance(instance.id)?;
    let mut record = store.find_checkpoint(checkpoint_of(&sleeping)?)?;
    record.state = State::Ready;
    record.last_error = Some("the memory file is gone".to_owned());
    store.observe_checkpoint(&record)?;
    store.observe_instance(
        waking.id,
        waking.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.advance_sleep(NOW, Instant::now())?;
    let current = store.find_instance(instance.id)?;
    assert_eq!(current.sleep, None);
    assert_eq!(current.desired, DesiredState::Running);
    assert_ne!(current.attempt, waking.attempt);
    assert_eq!(
        current.sleep_error.as_deref(),
        Some("the memory file is gone")
    );
    Ok(())
}

#[test]
fn test_callers_of_a_sleeping_service_are_held_by_name_and_by_ordinal() -> Result {
    let mut store = testing::store()?;
    let network: NetworkSpec = serde_json::from_value(
        serde_json::json!({"name": "backend", "services": ["db:5432"], "ordinals": {"db": 2}}),
    )?;
    let network = store.create_private_network(RequestId::new(), Valid::create(network)?)?;
    let attached = |role: &str| serde_json::json!({"network": network.id, role: ["db:5432"]});
    let mut definition = spec("one")?;
    definition.template.launch.private_network = Some(serde_json::from_value(attached("provide"))?);
    definition.template.launch.exposed_ports = vec![5432.try_into()?];
    let (workload, backend) = sleepers::service(&mut store, definition)?;
    let caller = InstanceSpec {
        private_network: Some(serde_json::from_value(attached("allow"))?),
        ..testing::small_spec("caller")
    };
    let caller = store
        .create_instance(new_instance(RequestId::new(), caller))?
        .instance;
    let caller = observe_running(&mut store, &caller)?;
    let wakes = |store: &ControllerStore| -> Result<Vec<Option<Wakes>>> {
        let routes = store.private_routes(node())?;
        Ok(routes.calls.iter().map(|call| call.wakes).collect())
    };
    let held = Some(Wakes::Workload(workload.id));

    // The service's own name may wait whenever the service can sleep.
    assert!(store.admission(&workload)?.hold);
    assert_eq!(wakes(&store)?, [held, None, None]);
    let view = store.private_service_view(caller.id, "db")?;
    assert_eq!((view.ready, view.wakes), (1, false));

    fall_asleep(&mut store, &backend)?;
    assert_eq!(wakes(&store)?, [held, held, None]);
    let view = store.private_service_view(caller.id, "db")?;
    assert_eq!((view.ready, view.wakes), (0, true));
    Ok(())
}

#[test]
fn test_a_plain_sandbox_that_sleeps_wakes_for_a_private_call() -> Result {
    let mut store = testing::store()?;
    let network: NetworkSpec =
        serde_json::from_value(serde_json::json!({"name": "backend", "services": ["db:5432"]}))?;
    let network = store.create_private_network(RequestId::new(), Valid::create(network)?)?;
    let attached = |role: &str| serde_json::json!({"network": network.id, role: ["db:5432"]});
    let mut create = |name: &str, sleep_after_ms, role: &str| -> Result<Instance> {
        let spec = InstanceSpec {
            sleep_after_ms,
            private_network: Some(serde_json::from_value(attached(role))?),
            published_ports: vec!["127.0.0.1:18432:5432".parse()?],
            ..testing::small_spec(name)
        };
        let created = store.create_instance(new_instance(RequestId::new(), spec))?;
        observe_running(&mut store, &created.instance)
    };
    let caller = create("caller", None, "allow")?;
    let database = create("database", Some(10 * MINUTE_MS), "provide")?;
    let routes = store.private_routes(node())?;
    let held = Some(Wakes::Instance(database.id));
    assert_eq!(routes.calls[0].wakes, held);
    assert_eq!(routes.sleepers, [] as [InstanceId; 0]);

    fall_asleep(&mut store, &database)?;
    let routes = store.private_routes(node())?;
    assert_eq!(routes.calls[0].backends, [] as [Endpoint; 0]);
    assert_eq!(routes.calls[0].wakes, held);
    assert_eq!(routes.sleepers, [database.id]);
    let view = store.private_service_view(caller.id, "db")?;
    assert_eq!((view.ready, view.wakes), (0, true));

    // While it wakes, its callers and its ports still wait for it.
    store.wake_instance(database.id, NOW)?;
    let routes = store.private_routes(node())?;
    assert_eq!(routes.calls[0].wakes, held);
    assert_eq!(routes.sleepers, [database.id]);
    Ok(())
}

#[test]
fn test_a_service_put_to_sleep_by_hand_holds_its_callers() -> Result {
    let mut store = testing::store()?;
    let mut definition = spec("one")?;
    definition.template.sleep_after_ms = None;
    let (workload, instance) = sleepers::service(&mut store, definition)?;
    assert!(!store.admission(&workload)?.hold);
    fall_asleep(&mut store, &instance)?;
    assert!(store.admission(&workload)?.hold);
    Ok(())
}
