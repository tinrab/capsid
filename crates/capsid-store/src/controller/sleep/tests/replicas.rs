use std::{collections::BTreeMap, slice, time::Instant};

use capsid_core::{Category, testing::Result, units::MINUTE_MS};
use capsid_model::{
    InstanceSpec, ProjectId, Valid,
    load::Wakes,
    private_network::{Endpoint, NetworkSpec},
    project::Limit,
    time::UnixMillis,
    workload::{Spec, Workload},
};

use crate::{
    controller::sleep::*,
    testing::{
        self, new_instance, node,
        sleepers::{self, NOW, captured, checkpoint_of, fall_asleep, observe_running},
    },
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
    assert_eq!(checkpoint.purpose, Purpose::Idle);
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
    store.observe_checkpoint(&restored, NOW)?;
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
    let checkpoint = checkpoint_of(&fall_asleep(&mut store, &first)?)?;
    let second = create(&mut store, project, "second")?;
    assert!(matches!(
        store.wake_instance(first.id, NOW),
        Err(error) if error.category() == Category::QuotaExceeded
    ));
    assert_eq!(store.find_checkpoint(checkpoint)?.state, State::Ready);
    store.explain_sleep(first.id, Some("no quota".into()), UnixMillis::now())?;
    assert!(store.find_instance(first.id)?.asleep());

    store.request_operation(
        second.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    store.observe_instance(
        second.id,
        second.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    store.wake_instance(first.id, NOW)?;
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
    store.observe_checkpoint(&record, NOW)?;
    store.advance_sleep(NOW, Instant::now())?;
    store.observe_instance(
        waking.id,
        waking.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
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
fn test_a_plain_sandbox_that_sleeps_wakes_for_a_private_call() -> Result {
    let mut store = testing::store()?;
    let network: NetworkSpec =
        serde_json::from_value(serde_json::json!({"name": "backend", "services": ["db:5432"]}))?;
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(network)?,
        UnixMillis::now(),
    )?;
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
    assert_eq!(routes.sleepers, []);

    fall_asleep(&mut store, &database)?;
    let routes = store.private_routes(node())?;
    assert_eq!(routes.calls[0].backends, [] as [Endpoint; 0]);
    assert_eq!(routes.calls[0].wakes, held);
    let sleeper = Sleeper {
        instance: database.id,
        arrived: Vec::new(),
    };
    assert_eq!(routes.sleepers, slice::from_ref(&sleeper));
    let view = store.private_service_view(caller.id, "db")?;
    assert_eq!((view.ready, view.wakes), (0, true));

    // While it wakes, its callers and its ports still wait for it.
    store.wake_instance(database.id, NOW)?;
    let routes = store.private_routes(node())?;
    assert_eq!(routes.calls[0].wakes, held);
    assert_eq!(routes.sleepers, [sleeper]);
    Ok(())
}
