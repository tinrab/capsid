use capsid_cluster_protocol::sessions::{Availability, Node};
use capsid_cluster_registry::testing::report;
use capsid_core::testing::Result;
use capsid_model::{
    InstanceSpec, NodeId, ObservedState, RequestId, Valid,
    cluster::Role,
    private_network::{self, NetworkSpec},
    time::UnixMillis,
    versions,
};
use capsid_placement::node::{Capability, Ingress, Report};
use capsid_store::{testing, testing::new_instance};

use crate::private_services::RouteTable;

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
    let nodes = [
        node(caller_node, 7001, &private),
        node(reachable, 7002, &private),
        node(without_capability, 7003, &[Capability::Execution]),
        node(unrelated, 7004, &private),
    ];

    let table = RouteTable::compile(&store, &nodes, Vec::new(), caller_node)?;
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
        RouteTable::compile(&store, &nodes, Vec::new(), caller_node)?.digest()?,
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
        RouteTable::compile(&store, &moved, Vec::new(), caller_node)?.digest()?,
        table.digest()?
    );

    let backend_table = RouteTable::compile(&store, &nodes, Vec::new(), reachable)?;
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
