use capsid_core::testing::Result;
use capsid_model::{
    Instance, NodeId, ObservedState, RequestId, Valid,
    drain::DrainRequest,
    durable::{ClassSpec, DEFAULT_OBJECT_IDLE_MS, DEFAULT_STORAGE_MIB, Settled, Shard},
    edge::{Destination, KeySource, RouteSpec},
    private_network::Endpoint,
    script::{Module, ModuleKind, Spec},
    time::UnixMillis,
};

use crate::{
    ControllerStore, NewInstance,
    scope::Scope,
    testing::{
        contact, new_instance, node, online, project, scripts::script_host_replica, silent,
        small_spec, store,
    },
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

// A new replica of the project's script host whose current attempt serves.
fn host(store: &mut ControllerStore) -> Result<Instance> {
    let (_, new) = script_host_replica(store)?;
    place(store, new)
}

// A new replica of the project's script host on another worker.
fn remote_host(store: &mut ControllerStore, node: NodeId) -> Result<Instance> {
    let (_, new) = script_host_replica(store)?;
    place(store, new.on(node))
}

fn place(store: &mut ControllerStore, new: NewInstance<'_>) -> Result<Instance> {
    let instance = store.create_instance(new)?.instance;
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
            changes: 0,
        },
        UnixMillis::now(),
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

// Three more workers, ordered as the leader fills replicas when each keeps
// as many.
fn workers() -> [NodeId; 3] {
    let mut nodes = [NodeId::new(), NodeId::new(), NodeId::new()];
    nodes.sort();
    nodes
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
        UnixMillis::from_ms(1),
    )?;
    assert_eq!(changed.revision, 2);
    assert_eq!(changed.spec.storage_limit_mib(), Some(64));

    let refused =
        serde_json::json!({"name": "rooms", "script": "chat", "export": "Room", "shards": 8});
    let result = store.update_durable_class(
        "rooms",
        RequestId::new(),
        Valid::create(update(refused.clone())?)?,
        None,
        UnixMillis::from_ms(1),
    );
    assert!(result.is_err(), "accepted {refused}");

    // A change that leaves the shards and the storage out keeps them.
    let kept = store.update_durable_class(
        "rooms",
        RequestId::new(),
        Valid::create(update(
            serde_json::json!({"name": "rooms", "script": "chat", "export": "Room"}),
        )?)?,
        None,
        UnixMillis::from_ms(1),
    )?;
    assert_eq!(
        (kept.spec.shard_count(), kept.spec.storage_mib),
        (SHARDS, Some(64))
    );
    Ok(())
}

#[test]
fn test_shards_spread_over_serving_hosts_and_move_when_an_attempt_ends() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    let first = host(&mut store)?;
    let second = host(&mut store)?;
    // An instance that is not a script host owns nothing.
    store.create_instance(new_instance(RequestId::new(), small_spec("web")))?;

    store.assign_durable_shards(UnixMillis::from_ms(10), &online(&[node()]))?;
    let shards = store.list_durable_shards("rooms")?;
    assert_eq!(owned_by(&shards, &first), 2);
    assert_eq!(owned_by(&shards, &second), 2);
    for shard in &shards {
        assert_eq!(shard.generation, 1);
        assert_eq!(shard.moved_at, UnixMillis::from_ms(10));
        assert_eq!(shard.replicas, vec![first.worker]);
    }

    // Owners that still serve keep their shards.
    store.assign_durable_shards(UnixMillis::from_ms(20), &online(&[node()]))?;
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

    // The first host's attempt ends; its shards go to the second host, which
    // then holds them all, at a new generation.
    store.end_attempt(
        &first,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    store.assign_durable_shards(UnixMillis::from_ms(30), &online(&[node()]))?;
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

    // A host that starts later takes none of the shards that just moved.
    let third = host(&mut store)?;
    store.assign_durable_shards(UnixMillis::from_ms(40), &online(&[node()]))?;
    assert_eq!(
        owned_by(&store.list_durable_shards("rooms")?, &second),
        usize::from(SHARDS)
    );

    // With no host serving, shards lose their owner and keep their
    // generation until the next owner takes them.
    for instance in [third, store.find_instance(second.id)?] {
        store.end_attempt(
            &instance,
            ObservedState::Stopped { outcome: None },
            UnixMillis::now(),
        )?;
    }
    store.assign_durable_shards(UnixMillis::from_ms(50), &online(&[node()]))?;
    let orphaned = store.list_durable_shards("rooms")?;
    assert!(orphaned.iter().all(|shard| shard.owner.is_none()));
    for (before, after) in moved.iter().zip(&orphaned) {
        assert_eq!(after.generation, before.generation);
        assert_eq!(after.replicas, before.replicas);
    }
    Ok(())
}

#[test]
fn test_an_owners_routes_name_the_workers_that_bind_the_class() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    let first = host(&mut store)?;
    store.assign_durable_shards(UnixMillis::from_ms(10), &online(&[node()]))?;
    let clients = |store: &ControllerStore| -> Result<Vec<NodeId>> {
        let routes = store.private_routes(first.worker)?.durables;
        assert!(
            routes
                .iter()
                .all(|route| route.clients == routes[0].clients)
        );
        Ok(routes[0].clients.clone())
    };
    assert_eq!(clients(&store)?, []);

    // An instance counts from the time it exists, on its own worker, and one
    // that binds another class doesn't.
    let [near, far, _] = workers();
    let bind = |store: &mut ControllerStore, name: &str, class: &str, worker| -> Result<_> {
        let mut spec = small_spec(name);
        spec.durables.insert(class.parse()?);
        let new = new_instance(RequestId::new(), spec).on(worker);
        Ok(store.create_instance(new)?.instance)
    };
    bind(&mut store, "caller", "rooms", near)?;
    bind(&mut store, "other", "lobbies", far)?;
    assert_eq!(clients(&store)?, [near]);
    let calling = store.private_routes(near)?.durables;
    assert_eq!(calling.len(), usize::from(SHARDS));
    assert!(calling.iter().all(|route| route.clients.is_empty()));

    // Another project's class of the same name is another class.
    let project = project(&mut store, "elsewhere")?;
    store.in_scope(Scope::Project(project), |store| {
        bind(store, "caller", "rooms", far)
    })?;
    assert_eq!(clients(&store)?, [near]);

    // The script hosts count once a script of theirs binds it.
    let hosts = remote_host(&mut store, far)?;
    assert_eq!(clients(&store)?, [near]);
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name": "front", "main": "index.js", "durables": {"ROOMS": "rooms"}
    }))?;
    let modules = vec![Module {
        name: "index.js".to_owned(),
        kind: ModuleKind::Esm,
        source: "export default {}".to_owned(),
    }];
    store.deploy_script(
        RequestId::new(),
        Valid::create(spec)?,
        modules,
        UnixMillis::from_ms(20),
    )?;
    let mut expected = vec![near, hosts.worker, first.worker];
    expected.sort();
    assert_eq!(clients(&store)?, expected);
    Ok(())
}

#[test]
fn test_a_durable_route_names_the_owner_of_each_shard() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    let first = host(&mut store)?;
    let now = UnixMillis::from_ms(10);
    store.assign_durable_shards(now, &online(&[node()]))?;
    let spec: RouteSpec = serde_json::from_value(serde_json::json!({
        "target": {"kind": "durable", "durable": "rooms", "key_header": "x-room"}
    }))?;
    store.put_route(&"rooms".parse()?, Valid::create(spec)?, now)?;

    let to = |store: &ControllerStore| -> Result<Destination> {
        let table = store.edge_table(now)?;
        let route = table
            .routes
            .into_iter()
            .find(|route| route.name.as_str() == "rooms")
            .ok_or("the route is missing from the table")?;
        Ok(route.to)
    };
    let class = store.find_durable_class("rooms")?;
    let Destination::Durable {
        class: id,
        name,
        key,
        shards,
    } = to(&store)?
    else {
        return Err("the route leads elsewhere".into());
    };
    assert_eq!((id, name.as_str()), (class.id, "rooms"));
    assert_eq!(
        key,
        KeySource::Header {
            header: "x-room".to_owned()
        }
    );
    assert_eq!(shards.len(), usize::from(SHARDS));
    assert!(
        shards
            .iter()
            .all(|shard| shard.generation == 1 && shard.owner == Some(endpoint(&first)))
    );

    store.remove_durable_class("rooms")?;
    assert_eq!(to(&store)?, Destination::Missing);
    Ok(())
}

#[test]
fn test_replicas_are_the_owners_worker_and_two_live_others() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    let [b, c, d] = workers();
    let first = host(&mut store)?;
    let a = first.worker;
    // A worker the leader doesn't hear from, and a draining one, take none.
    store.drain_node(
        d,
        Valid::create(DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        })?,
        UnixMillis::from_ms(0),
    )?;
    let mut contacts = online(&[a, b, c, d]);
    contacts[1] = silent(b, 0);
    store.assign_durable_shards(UnixMillis::from_ms(10), &contacts)?;
    for shard in store.list_durable_shards("rooms")? {
        assert_eq!(shard.replicas, vec![a, c]);
        assert_eq!(shard.previous, [] as [NodeId; 0]);
        assert_eq!(shard.generation, 1);
    }

    // A third live worker joins the replicas at a new generation, and the
    // owner claims it from the replicas before.
    store.assign_durable_shards(UnixMillis::from_ms(20), &online(&[a, b, c, d]))?;
    let shards = store.list_durable_shards("rooms")?;
    for shard in &shards {
        assert_eq!(shard.replicas, vec![a, c, b]);
        assert_eq!(shard.previous, vec![a, c]);
        assert_eq!(shard.generation, 2);
    }

    let routes = store.private_routes(b)?;
    assert_eq!(routes.durables.len(), usize::from(SHARDS));
    assert!(
        routes
            .durables
            .iter()
            .all(|route| !route.call_only && route.previous == vec![a, c])
    );
    assert_eq!(store.private_routes(d)?.durables, Vec::new());

    // Only the owner's worker settles the shards it claimed, at their
    // generation.
    let settled: Vec<Settled> = shards
        .iter()
        .map(|shard| Settled {
            class: shard.class,
            shard: shard.index,
            generation: shard.generation,
        })
        .collect();
    store.settle_durable_shards(b, &settled)?;
    let stale: Vec<Settled> = settled
        .iter()
        .map(|settled| Settled {
            generation: 1,
            ..*settled
        })
        .collect();
    store.settle_durable_shards(a, &stale)?;
    assert_eq!(store.list_durable_shards("rooms")?, shards);
    store.settle_durable_shards(a, &settled)?;
    for shard in store.list_durable_shards("rooms")? {
        assert_eq!(shard.previous, [] as [NodeId; 0]);
        assert_eq!(shard.generation, 2);
    }

    // A draining replica is replaced by a live worker.
    store.drain_node(
        c,
        Valid::create(DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        })?,
        UnixMillis::from_ms(30),
    )?;
    store.resume_node(d, RequestId::new(), UnixMillis::from_ms(30))?;
    store.assign_durable_shards(UnixMillis::from_ms(40), &online(&[a, b, c, d]))?;
    for shard in store.list_durable_shards("rooms")? {
        assert_eq!(shard.replicas, vec![a, b, d]);
        assert_eq!(shard.previous, vec![a, c, b]);
        assert_eq!(shard.generation, 3);
    }
    assert!(store.instance_owns_durable_shards(first.id)?);
    Ok(())
}

#[test]
fn test_a_silent_workers_shards_move_after_its_lease_and_a_margin() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    let [b, c, d] = workers();
    let first = host(&mut store)?;
    let a = first.worker;
    store.assign_durable_shards(UnixMillis::from_ms(10), &online(&[a, b, c]))?;
    let before = store.list_durable_shards("rooms")?;
    assert!(before.iter().all(|shard| shard.replicas == vec![a, b, c]));
    let second = remote_host(&mut store, b)?;

    // Until the first worker's lease and the margin pass, its shards wait,
    // and say why; its host still counts as serving.
    for silence in [0, 5_000, 19_999] {
        let contacts = [silent(a, silence), contact(b), contact(c)];
        store.assign_durable_shards(UnixMillis::from_ms(20), &contacts)?;
        let waiting = store.list_durable_shards("rooms")?;
        for (old, new) in before.iter().zip(&waiting) {
            assert_eq!(new.owner, old.owner);
            assert_eq!(new.generation, old.generation);
            assert!(
                new.waiting
                    .as_deref()
                    .is_some_and(|reason| reason.contains("out of contact")),
                "{new:?}"
            );
        }
    }

    // Without a majority of the replicas reachable, they still wait.
    let contacts = [silent(a, 20_000), contact(b), silent(c, 20_000)];
    store.assign_durable_shards(UnixMillis::from_ms(30), &contacts)?;
    for shard in store.list_durable_shards("rooms")? {
        assert_eq!(shard.owner, Some(endpoint(&first)));
        assert!(
            shard
                .waiting
                .as_deref()
                .is_some_and(|reason| reason.contains("majority"))
        );
    }

    // Then they move to the host on the second worker, whose replicas the
    // lost worker's no longer is, and a fourth worker replaces it.
    let contacts = [silent(a, 20_000), contact(b), contact(c), contact(d)];
    store.assign_durable_shards(UnixMillis::from_ms(40), &contacts)?;
    for (old, new) in before.iter().zip(store.list_durable_shards("rooms")?) {
        assert_eq!(new.owner, Some(endpoint(&second)));
        assert_eq!(new.generation, old.generation + 1);
        assert_eq!(new.replicas, vec![b, c, d]);
        assert_eq!(new.previous, vec![a, b, c]);
        assert_eq!(new.waiting, None);
    }

    // Forgetting the lost worker drops it from every shard.
    store.forget_worker(a, RequestId::new(), UnixMillis::from_ms(50))?;
    for shard in store.list_durable_shards("rooms")? {
        assert_eq!(shard.previous, vec![b, c]);
        assert!(!shard.replicas.contains(&a));
    }
    assert!(!store.instance_owns_durable_shards(first.id)?);

    // Without the last worker that has its storage a shard is lost, and
    // doesn't start again empty on one that was still to get it.
    for node in [b, c] {
        store.forget_worker(node, RequestId::new(), UnixMillis::from_ms(60))?;
    }
    store.assign_durable_shards(UnixMillis::from_ms(70), &[contact(d)])?;
    for shard in store.list_durable_shards("rooms")? {
        assert!(shard.lost);
        assert_eq!((shard.owner, shard.replicas), (None, vec![]));
    }
    Ok(())
}
