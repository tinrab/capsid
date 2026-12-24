use capsid_core::{testing::Result, units::MIB};
use capsid_model::{
    Instance, NodeId, ObservedState, RequestId, Valid,
    drain::DrainRequest,
    durable::{
        ClassSpec, DEFAULT_OBJECT_IDLE_MS, DEFAULT_STORAGE_MIB, MoveReason, Settled, Shard,
        ShardReport, ShardUse, shard_of,
    },
    edge::{Destination, KeySource, RouteSpec},
    event::{Detail, Kind},
    private_network::Endpoint,
    profile::{Ceiling, LimitsUpdate},
    project::Limit,
    script::{Module, ModuleKind, Spec},
    time::UnixMillis,
    usage::{Meter, Query},
};

use crate::{
    ControllerStore, EventFilter, NewInstance,
    scope::Scope,
    testing::{
        contact, limited_project, new_instance, node, online, project,
        scripts::script_host_replica, silent, small_spec, store,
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
    store.assign_durable_shards(UnixMillis::from_ms(10), &online(&[node()]))?;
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
fn test_a_workers_routes_name_its_shards_and_the_removed_classes() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    assert!(store.has_durable_routes()?);
    let first = host(&mut store)?;
    store.assign_durable_shards(UnixMillis::from_ms(10), &online(&[node()]))?;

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
    assert!(!store.has_durable_routes()?);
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
    let caller = bind(&mut store, "caller", "rooms", near)?;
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
    assert_eq!(caller.worker, near);
    Ok(())
}

#[test]
fn test_shards_even_out_over_hosts_once_they_have_settled() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    let first = host(&mut store)?;
    store.assign_durable_shards(UnixMillis::from_ms(10), &online(&[node()]))?;
    assert_eq!(
        owned_by(&store.list_durable_shards("rooms")?, &first),
        usize::from(SHARDS)
    );

    // A shard stays where it moved last for a while.
    let second = host(&mut store)?;
    // A host on a worker the leader doesn't hear from takes none.
    let far = remote_host(&mut store, NodeId::new())?;
    store.assign_durable_shards(UnixMillis::from_ms(20), &online(&[node()]))?;
    let settled = store.list_durable_shards("rooms")?;
    assert_eq!(owned_by(&settled, &first), usize::from(SHARDS));

    let later = UnixMillis::from_ms(30_010);
    store.assign_durable_shards(later, &online(&[node()]))?;
    let spread = store.list_durable_shards("rooms")?;
    assert_eq!(owned_by(&spread, &first), 2);
    assert_eq!(owned_by(&spread, &second), 2);
    assert_eq!(owned_by(&spread, &far), 0);
    for (before, after) in settled.iter().zip(&spread) {
        if after.owner == Some(endpoint(&second)) {
            assert_eq!(after.generation, before.generation + 1);
            assert_eq!(after.moved_at, later);
        } else {
            assert_eq!(after, before);
        }
    }

    // Counts that differ by at most one stay.
    store.assign_durable_shards(UnixMillis::from_ms(90_000), &online(&[node()]))?;
    assert_eq!(store.list_durable_shards("rooms")?, spread);

    // The far host's worker routes its calls to every shard, and keeps none.
    let routes = store.private_routes(far.worker)?;
    assert_eq!(routes.durables.len(), usize::from(SHARDS));
    assert!(routes.durables.iter().all(|route| route.call_only));
    let owned = store.private_routes(first.worker)?;
    assert!(owned.durables.iter().all(|route| !route.call_only));
    Ok(())
}

#[test]
fn test_the_owner_of_a_keys_shard_is_found_by_class_and_key() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    let (class, unowned) = store.find_durable_shard("rooms", "room-1")?;
    assert_eq!(unowned.index, shard_of("room-1", SHARDS));
    assert_eq!(unowned.owner, None);

    let first = host(&mut store)?;
    store.assign_durable_shards(UnixMillis::from_ms(10), &online(&[node()]))?;
    let (found, owned) = store.find_durable_shard(class.id, "room-1")?;
    assert_eq!(found.id, class.id);
    assert_eq!(owned.owner, Some(endpoint(&first)));
    assert!(store.find_durable_shard("rooms", "bad/key").is_err());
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
    Ok(())
}

#[test]
fn test_a_host_on_any_live_worker_takes_shards_with_their_storage() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    let [b, c, d] = workers();
    let first = host(&mut store)?;
    let a = first.worker;
    let contacts = online(&[a, b, c, d]);
    store.assign_durable_shards(UnixMillis::from_ms(10), &online(&[a, b, c]))?;
    let settled = store.list_durable_shards("rooms")?;
    let far = remote_host(&mut store, d)?;
    store.assign_durable_shards(UnixMillis::from_ms(30_010), &contacts)?;
    let spread = store.list_durable_shards("rooms")?;
    assert_eq!(owned_by(&spread, &far), 2);
    for (before, after) in settled.iter().zip(&spread) {
        if after.owner == Some(endpoint(&far)) {
            // The new owner's worker comes first, then the best of the old.
            assert_eq!(after.replicas, vec![d, a, b]);
            assert_eq!(after.previous, before.replicas);
            assert_eq!(after.generation, before.generation + 1);
        } else {
            assert_eq!(after, before);
        }
    }

    // A shard still being copied stays where it is.
    store.assign_durable_shards(UnixMillis::from_ms(90_000), &contacts)?;
    assert_eq!(store.list_durable_shards("rooms")?, spread);
    Ok(())
}

// A worker's report counts once: requests to its sandboxes for the meter and
// the metrics, its commits, and, from the worker that keeps a shard, the
// shard's size, which the quota counts and, past it, the routes say.
#[test]
fn test_shard_reports_meter_requests_and_sizes_that_fill_the_quota() -> Result {
    let mut store = store()?;
    let team = limited_project(&mut store, "team", vec![(Limit::DurableMib, Some(2))])?;
    store.set_scope(Scope::Project(team.id));
    deploy(&mut store)?;
    class(&mut store)?;
    let first = host(&mut store)?;
    store.assign_durable_shards(UnixMillis::from_ms(10), &online(&[node()]))?;
    let class = store.find_durable_class("rooms")?;
    let report = ShardReport {
        sequence: 7,
        shards: vec![ShardUse {
            class: class.id,
            shard: 1,
            requests: 3,
            commits: 2,
            stored_bytes: Some(MIB),
        }],
        commit_times: Vec::new(),
        keys: Vec::new(),
    };
    let now = UnixMillis::from_ms(20);
    store.report_durable_shards(first.worker, &report, now)?;
    // The same report again, as after a lost answer, counts nothing more.
    store.report_durable_shards(first.worker, &report, now)?;
    // Another worker keeps no copy here, so its size says nothing.
    let other = ShardReport {
        sequence: 1,
        shards: vec![ShardUse {
            stored_bytes: Some(64 * MIB),
            ..report.shards[0].clone()
        }],
        ..report.clone()
    };
    store.report_durable_shards(NodeId::new(), &other, now)?;
    let shards = store.list_durable_shards("rooms")?;
    assert_eq!(shards[1].stored_bytes, MIB);
    assert_eq!(
        store.project_usage(class.project)?.get(Limit::DurableMib),
        1
    );
    let measures = store.measures(Scope::All)?;
    let shard = &measures.durables[0].shards[1];
    // The second worker's report of the same shard counts as its own.
    assert_eq!((shard.requests, shard.commits), (6, 4));
    let requests = store
        .usage_totals(Scope::Project(team.id), &Query::default())?
        .iter()
        .find(|total| total.meter == Meter::DurableRequests)
        .map(|total| total.milli);
    assert_eq!(requests, Some(6000));
    assert!(
        store
            .private_routes(first.worker)?
            .durables
            .iter()
            .all(|route| !route.storage_full)
    );

    // At the quota, commits that grow an object stop.
    let full = ShardReport {
        sequence: 8,
        shards: vec![ShardUse {
            requests: 0,
            commits: 0,
            stored_bytes: Some(2 * MIB),
            ..report.shards[0].clone()
        }],
        ..report
    };
    store.report_durable_shards(first.worker, &full, now)?;
    assert!(
        store
            .private_routes(first.worker)?
            .durables
            .iter()
            .all(|route| route.storage_full)
    );
    Ok(())
}

// A shard's new owner is an event of its class, with the generation it moves
// from and to, and why.
#[test]
fn test_an_owner_change_is_an_event_with_its_reason() -> Result {
    let mut store = store()?;
    deploy(&mut store)?;
    class(&mut store)?;
    let first = host(&mut store)?;
    let second = host(&mut store)?;
    store.assign_durable_shards(UnixMillis::from_ms(10), &online(&[node()]))?;
    store.end_attempt(
        &first,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    store.assign_durable_shards(UnixMillis::from_ms(20), &online(&[node()]))?;
    let page = store.list_events(&EventFilter {
        scope: Scope::All,
        after: None,
        kinds: vec![Kind::DurableShard],
        name: None,
        limit: 100,
    })?;
    let reasons: Vec<(MoveReason, u64)> = page
        .events
        .iter()
        .flat_map(|event| &event.details)
        .filter_map(|detail| match detail {
            Detail::ShardMoved {
                reason,
                to,
                generation,
                ..
            } if *to == second.id || *to == first.id => Some((*reason, *generation)),
            _ => None,
        })
        .collect();
    assert_eq!(
        reasons
            .iter()
            .filter(|(reason, _)| *reason == MoveReason::Assign)
            .count(),
        usize::from(SHARDS)
    );
    assert_eq!(
        reasons
            .iter()
            .filter(|(reason, generation)| *reason == MoveReason::Failover && *generation == 2)
            .count(),
        2
    );
    assert!(page.events.iter().all(|event| {
        event
            .name
            .as_deref()
            .is_some_and(|name| name.starts_with("rooms/"))
    }));
    Ok(())
}

// A class takes its shards and storage from the profile's defaults, and a
// ceiling below what it asks for refuses it.
#[test]
fn test_a_class_takes_its_shards_and_storage_within_the_ceilings() -> Result {
    let mut store = store()?;
    let team = limited_project(&mut store, "team", Vec::new())?;
    store.set_scope(Scope::Project(team.id));
    deploy(&mut store)?;
    store.restrict_project(&LimitsUpdate {
        ceilings: vec![
            (Ceiling::DurableShards, Some(8)),
            (Ceiling::DurableStorageMib, Some(512)),
            (Ceiling::DurableWaiting, Some(16)),
        ],
        ..LimitsUpdate::default()
    })?;
    let spec: ClassSpec = serde_json::from_value(serde_json::json!({
        "name": "rooms", "script": "chat", "export": "Room"
    }))?;
    let created = store.create_durable_class(
        RequestId::new(),
        Valid::create(spec)?,
        None,
        UnixMillis::from_ms(0),
    )?;
    assert_eq!(
        (created.spec.shards, created.spec.storage_mib),
        (Some(8), Some(512))
    );

    let spec: ClassSpec = serde_json::from_value(serde_json::json!({
        "name": "big", "script": "chat", "export": "Room", "shards": 16
    }))?;
    assert!(
        store
            .create_durable_class(
                RequestId::new(),
                Valid::create(spec)?,
                None,
                UnixMillis::from_ms(0)
            )
            .is_err()
    );

    let host = host(&mut store)?;
    let view = store.script_host_view(host.attempt)?;
    assert_eq!(view.durables[0].limits.waiting, 16);
    Ok(())
}
