use capsid_core::testing::Result;
use capsid_model::{
    Instance, NodeId, ObservedState, OperationKind, RequestId, Valid,
    durable::{ClassSpec, DEFAULT_OBJECT_IDLE_MS, DEFAULT_STORAGE_MIB, Shard},
    private_network::Endpoint,
    script::{Module, ModuleKind, Spec},
    time::UnixMillis,
};

use crate::{
    ControllerStore,
    testing::{new_instance, small_spec, store},
};

const SHARDS: u16 = 4;

fn deploy(store: &mut ControllerStore) -> Result {
    let spec: Spec =
        serde_json::from_value(serde_json::json!({"name": "chat", "main": "index.js"}))?;
    let modules = vec![Module {
        name: "index.js".to_owned(),
        kind: ModuleKind::Esm,
        source: "export class Room {}\nexport default {}".to_owned(),
    }];
    store.deploy_script(
        RequestId::new(),
        Valid::create(spec)?,
        modules,
        UnixMillis::from_ms(0),
    )?;
    Ok(())
}

fn class(store: &mut ControllerStore) -> Result {
    let spec: ClassSpec = serde_json::from_value(serde_json::json!({
        "name": "rooms", "script": "chat", "export": "Room", "shards": SHARDS
    }))?;
    store.create_durable_class(
        RequestId::new(),
        Valid::create(spec)?,
        None,
        UnixMillis::from_ms(0),
    )?;
    Ok(())
}

// A script host whose current attempt serves.
fn host(store: &mut ControllerStore, name: &str) -> Result<Instance> {
    let mut spec = small_spec(name);
    spec.script_host = true;
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance;
    serve(store, &instance)?;
    Ok(store.find_instance(instance.id)?)
}

fn serve(store: &mut ControllerStore, instance: &Instance) -> Result {
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
    )?;
    Ok(())
}

fn endpoint(instance: &Instance) -> Endpoint {
    Endpoint {
        instance: instance.id,
        attempt: instance.attempt,
        node: instance.worker,
    }
}

fn owned_by(shards: &[Shard], instance: &Instance) -> usize {
    shards
        .iter()
        .filter(|shard| shard.owner == Some(endpoint(instance)))
        .count()
}

#[test]
fn test_a_script_class_gets_its_shards_without_owners() -> Result {
    let mut store = store()?;
    // A class can come before its script, so the script's first version
    // can bind it.
    class(&mut store)?;
    deploy(&mut store)?;
    let shards = store.list_durable_shards("rooms")?;
    assert_eq!(shards.len(), usize::from(SHARDS));
    assert!(
        shards
            .iter()
            .enumerate()
            .all(|(index, shard)| usize::from(shard.index) == index
                && shard.owner.is_none()
                && shard.generation == 0)
    );

    // Without a script host, nothing owns them.
    store.assign_durable_shards(UnixMillis::from_ms(10))?;
    assert_eq!(store.list_durable_shards("rooms")?, shards);

    assert!(
        store
            .activate_durable("rooms", "room-1", UnixMillis::from_ms(10), &[])
            .is_err()
    );
    assert!(store.list_durables("rooms").is_err());
    assert!(store.remove_script("chat").is_err());

    store.remove_durable_class("rooms")?;
    assert!(store.list_durable_shards("rooms").is_err());
    store.remove_script("chat")?;
    Ok(())
}

#[test]
fn test_a_script_class_keeps_its_backing_and_shards() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    let update = |definition: serde_json::Value| -> Result<ClassSpec> {
        Ok(serde_json::from_value(definition)?)
    };

    let changed = store.update_durable_class(
        "rooms",
        RequestId::new(),
        Valid::create(update(serde_json::json!({
            "name": "rooms", "script": "chat", "export": "Lobby", "shards": SHARDS,
            "storage_mib": 64, "idle_ms": 9000
        }))?)?,
        None,
    )?;
    assert_eq!(changed.revision, 2);
    assert_eq!(changed.spec.storage_limit_mib(), Some(64));

    for refused in [
        serde_json::json!({"name": "rooms", "script": "chat", "export": "Room", "shards": 8}),
        serde_json::json!({"name": "rooms", "script": "chat", "export": "Room"}),
    ] {
        let result = store.update_durable_class(
            "rooms",
            RequestId::new(),
            Valid::create(update(refused.clone())?)?,
            None,
        );
        assert!(result.is_err(), "accepted {refused}");
    }
    Ok(())
}

#[test]
fn test_shards_spread_over_serving_hosts_and_move_when_an_attempt_ends() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    let first = host(&mut store, "host-1")?;
    let second = host(&mut store, "host-2")?;
    // An instance that is not a script host owns nothing.
    store.create_instance(new_instance(RequestId::new(), small_spec("web")))?;

    store.assign_durable_shards(UnixMillis::from_ms(10))?;
    let shards = store.list_durable_shards("rooms")?;
    assert_eq!(owned_by(&shards, &first), 2);
    assert_eq!(owned_by(&shards, &second), 2);
    for shard in &shards {
        assert_eq!(shard.generation, 1);
        assert_eq!(shard.moved_at, UnixMillis::from_ms(10));
        assert_eq!(shard.replicas, vec![first.worker]);
    }

    // Owners that still serve keep their shards.
    store.assign_durable_shards(UnixMillis::from_ms(20))?;
    assert_eq!(store.list_durable_shards("rooms")?, shards);

    let view = store.script_host_view(first.attempt)?;
    assert_eq!(view.durables.len(), 1);
    assert_eq!(view.durables[0].shards, SHARDS);
    assert_eq!(view.durables[0].export, "Room");
    assert_eq!(view.durables[0].owned.len(), 2);
    assert_eq!(
        (view.durables[0].storage_mib, view.durables[0].idle_ms),
        (DEFAULT_STORAGE_MIB, DEFAULT_OBJECT_IDLE_MS)
    );

    // The first host restarts with a new attempt; its shards go to the
    // second host, which then holds them all, at a new generation.
    store.request_operation(first.id, RequestId::new(), OperationKind::Stop)?;
    let stopping = store.find_instance(first.id)?;
    store.end_attempt(&stopping, ObservedState::Stopped { outcome: None })?;
    store.assign_durable_shards(UnixMillis::from_ms(30))?;
    let moved = store.list_durable_shards("rooms")?;
    assert_eq!(owned_by(&moved, &second), usize::from(SHARDS));
    for (before, after) in shards.iter().zip(&moved) {
        let expected = if before.owner == Some(endpoint(&first)) {
            2
        } else {
            1
        };
        assert_eq!(after.generation, expected);
    }
    assert_eq!(
        store.script_host_view(first.attempt)?.durables[0].owned,
        Vec::new()
    );

    store.request_operation(first.id, RequestId::new(), OperationKind::Start)?;
    let restarted = store.find_instance(first.id)?;
    assert_ne!(restarted.attempt, first.attempt);
    serve(&mut store, &restarted)?;
    store.assign_durable_shards(UnixMillis::from_ms(40))?;
    assert_eq!(
        owned_by(&store.list_durable_shards("rooms")?, &second),
        usize::from(SHARDS)
    );

    // With no host serving, shards lose their owner and keep their
    // generation until the next owner takes them.
    for instance in [restarted, store.find_instance(second.id)?] {
        store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
        let stopping = store.find_instance(instance.id)?;
        store.end_attempt(&stopping, ObservedState::Stopped { outcome: None })?;
    }
    store.assign_durable_shards(UnixMillis::from_ms(50))?;
    let orphaned = store.list_durable_shards("rooms")?;
    assert!(orphaned.iter().all(|shard| shard.owner.is_none()));
    for (before, after) in moved.iter().zip(&orphaned) {
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.replicas, before.replicas);
    }
    Ok(())
}

#[test]
fn test_a_workers_routes_name_its_shards_and_the_removed_classes() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    assert!(store.has_script_durables()?);
    let first = host(&mut store, "host-1")?;
    store.assign_durable_shards(UnixMillis::from_ms(10))?;

    let routes = store.private_routes(first.worker)?;
    assert_eq!(routes.durables.len(), usize::from(SHARDS));
    let class = store.find_durable_class("rooms")?;
    for (index, route) in routes.durables.iter().enumerate() {
        assert_eq!(usize::from(route.shard), index);
        assert_eq!(
            (route.class, route.project, route.shards, route.generation),
            (class.id, class.project, SHARDS, 1)
        );
        assert_eq!(route.owner, Some(endpoint(&first)));
        assert_eq!(route.storage_mib, DEFAULT_STORAGE_MIB);
    }
    assert_eq!(routes.removed_durables, Vec::new());
    assert_eq!(store.private_routes(NodeId::new())?.durables, Vec::new());

    store.remove_durable_class("rooms")?;
    let routes = store.private_routes(first.worker)?;
    assert_eq!(routes.durables, Vec::new());
    assert_eq!(routes.removed_durables, vec![class.id]);
    assert!(!store.has_script_durables()?);
    Ok(())
}
