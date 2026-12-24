use std::time::Duration;

use capsid_cluster_protocol::sessions::{Availability, Node};
use capsid_cluster_registry::testing::report;
use capsid_core::testing::Result;
use capsid_durable_storage::KeySeat;
use capsid_host::StateRoot;
use capsid_identity::ControllerCredentials;
use capsid_model::{
    InstanceSpec, NamedCreation, NodeId, ObservedState, RequestId, Valid,
    cluster::{Marks, Role},
    durable::ClassSpec,
    private_network::{self, NetworkSpec},
    run::RunSource,
    time::UnixMillis,
    versions,
};
use capsid_placement::node::{Capability, Ingress, Report};
use capsid_protocol::ContentDigest;
use capsid_store::{ClassSource, ControllerStore, testing, testing::new_instance};

use crate::{private_services::RouteTable, published_ports::Openers, testing::Cluster};

pub(crate) fn node(id: NodeId, port: u16, capabilities: &[Capability]) -> Node {
    Node {
        returning: false,
        adopted: false,
        awaited: false,
        loss: None,
        draining: false,
        lost: false,
        id,
        role: Role::Worker,
        marks: Marks::default(),
        availability: Availability::Online,
        agent: None,
        controller_epoch: None,
        last_sequence: None,
        observation_age_ms: None,
        report: Some(Report {
            capabilities: capabilities.iter().copied().collect(),
            ingress: Some(Ingress::Direct {
                version: versions::CLUSTER_PROTOCOL,
                endpoint: ([10, 0, 0, 10], port).into(),
            }),
            ..report(id)
        }),
    }
}

#[test]
fn test_route_tables_keep_backends_on_reachable_workers_and_reach_every_worker() -> Result {
    let mut store = testing::store()?;
    let spec: NetworkSpec = serde_json::from_value(serde_json::json!({
        "name": "app", "services": ["db:5432"]
    }))?;
    let network =
        store.create_private_network(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let caller_node = NodeId::new();
    let reachable = NodeId::new();
    let without_capability = NodeId::new();
    let unrelated = NodeId::new();
    let make = |name: &str, provide: &[&str], allow: &[&str]| -> Result<InstanceSpec> {
        Ok(serde_json::from_value(serde_json::json!({
            "name":name,"image":format!("sha256:{}", "a".repeat(64)),"argv":["app"],"environment":{},
            "resources":capsid_model::Resources::default(),
            "private_network":{"network":network.id,"provide":provide,"allow":allow}
        }))?)
    };
    store.create_instance(
        new_instance(RequestId::new(), make("caller", &[], &["db:5432"])?).on(caller_node),
    )?;
    for (name, worker) in [("near", reachable), ("far", without_capability)] {
        let backend = store
            .create_instance(
                new_instance(RequestId::new(), make(name, &["db:5432"], &[])?).on(worker),
            )?
            .instance;
        store.observe_instance(
            backend.id,
            backend.attempt,
            ObservedState::Running {
                readiness: None,
                application_ready: true,
                sidecars: Vec::new(),
            },
            UnixMillis::now(),
        )?;
    }
    let private = [Capability::Execution, Capability::PrivateNetworks];
    let now = UnixMillis::now();
    let nodes = [
        node(caller_node, 7001, &private),
        node(reachable, 7002, &private),
        node(without_capability, 7003, &[Capability::Execution]),
        node(unrelated, 7004, &private),
    ];

    let openers = Openers::default();
    let table = RouteTable::compile(&store, &nodes, &openers, Vec::new(), caller_node, now)?;
    let [call] = table.routes.calls.as_slice() else {
        return Err("expected one call route".into());
    };
    assert_eq!(
        call.backends.iter().map(|b| b.node).collect::<Vec<_>>(),
        [reachable]
    );
    // Any worker may hold the blob of an object that a sandbox here reads.
    assert!(table.ingress.contains_key(&reachable));
    assert!(table.ingress.contains_key(&unrelated));
    assert_eq!(
        RouteTable::compile(&store, &nodes, &openers, Vec::new(), caller_node, now)?.digest()?,
        table.digest()?
    );

    let moved = [
        node(caller_node, 7001, &private),
        node(reachable, 7002, &private),
        node(without_capability, 7003, &[Capability::Execution]),
        node(unrelated, 7005, &private),
    ];
    // Another worker's move reaches the table, since it may hold blobs.
    assert_ne!(
        RouteTable::compile(&store, &moved, &openers, Vec::new(), caller_node, now)?.digest()?,
        table.digest()?
    );

    let backend_table = RouteTable::compile(&store, &nodes, &openers, Vec::new(), reachable, now)?;
    assert_eq!(
        backend_table.routes.calls,
        [] as [private_network::CallRoute; 0]
    );
    assert_eq!(backend_table.ingress, table.ingress);
    let [serve] = backend_table.routes.serves.as_slice() else {
        return Err("expected one serve route".into());
    };
    assert_eq!(
        serve.callers.iter().map(|c| c.node).collect::<Vec<_>>(),
        [caller_node]
    );
    Ok(())
}

// A durable's sandbox that runs on a new worker, for a key of a class that
// keeps storage.
fn seated(store: &mut ControllerStore, now: UnixMillis) -> Result<NodeId> {
    let spec: ClassSpec = serde_json::from_value(serde_json::json!({
        "name": "chat", "image": "python", "port": 8080, "storage_mib": 8, "shards": 4,
        "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32}
    }))?;
    let source = ClassSource {
        manifest: ContentDigest::of(b"manifest"),
        sandbox: testing::small_spec("chat"),
    };
    store.create_durable_class(RequestId::new(), Valid::create(spec)?, Some(source), now)?;
    let worker = NodeId::new();
    let durable = store
        .activate_durable("chat", "room-1", now, &[testing::candidate(worker)])?
        .durable;
    let request = RequestId::derived(durable.request_id, "run/1");
    let intent = store.get_run_intent(request)?.ok_or("no run")?;
    let RunSource::Resolved { manifest, spec } = intent.source else {
        return Err("the run isn't resolved".into());
    };
    let creation = NamedCreation {
        run: intent.run,
        manifest,
    };
    let new = new_instance(request, *spec).on(worker).run(creation);
    let instance = store.create_instance(new)?.instance;
    testing::sleepers::observe_running(store, &instance)?;
    store.advance_durables(now, &[testing::candidate(worker)], &[])?;
    Ok(worker)
}

#[test]
fn test_a_table_proves_the_seats_of_its_worker_and_stays_the_same_between_polls() -> Result {
    let cluster = Cluster::create()?;
    let mut store = testing::store()?;
    let now = UnixMillis::now();
    let worker = seated(&mut store, now)?;
    let nodes = [node(worker, 7001, &[Capability::Execution])];
    let signatory = store.authority().signatory();
    signatory.install(ControllerCredentials::load(&StateRoot::new(
        cluster.path(),
    ))?)?;

    let openers = Openers::default();
    let table = RouteTable::compile(&store, &nodes, &openers, Vec::new(), worker, now)?;
    let [seat] = table.routes.seats.as_slice() else {
        return Err("the worker has no seat".into());
    };
    let voucher = table.seats.get(&seat.instance).ok_or("no voucher")?;
    let info = &cluster.identity.info;
    let opened = voucher.open::<KeySeat>(info, Some(worker), now)?;
    assert_eq!(opened.grant, KeySeat::of(seat));
    assert!(
        voucher
            .open::<KeySeat>(info, Some(NodeId::new()), now)
            .is_err()
    );
    let ended = now + Duration::from_hours(1);
    assert!(voucher.open::<KeySeat>(info, Some(worker), ended).is_err());

    let later = now + Duration::from_mins(1);
    let polled = RouteTable::compile(&store, &nodes, &openers, Vec::new(), worker, later)?;
    assert_eq!(polled.digest()?, table.digest()?);
    let other = RouteTable::compile(&store, &nodes, &openers, Vec::new(), NodeId::new(), now)?;
    assert!(other.seats.is_empty());
    Ok(())
}
