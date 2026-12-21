use capsid_cluster_protocol::sessions::{Availability, Node};
use capsid_core::testing::Result;
use capsid_model::{
    InstanceSpec, NodeId, ObservedState, RequestId, RuntimeMode, Valid,
    cluster::Role,
    private_network::{self, NetworkSpec},
    versions,
};
use capsid_placement::node::{Capability, Capacity, Ingress, Report};
use capsid_store::{testing, testing::new_instance};

use crate::private_services::RouteTable;

pub(crate) fn node(id: NodeId, port: u16, capabilities: &[Capability]) -> Node {
    Node {
        returning: false,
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
            restore: None,
            peer_network: None,
            edge: None,
            edge_tls: None,
            edge_addresses: None,
            capabilities: capabilities.iter().copied().collect(),
            ingress: Some(Ingress::Direct {
                version: versions::CLUSTER_PROTOCOL,
                endpoint: ([10, 0, 0, 10], port).into(),
            }),
            scheduling: None,
            execution_error: None,
            id,
            boot_id: RequestId::new().to_string().into(),
            architecture: "x86_64".into(),
            operating_system: "linux".into(),
            runtimes: Default::default(),
            guest_assets: None,
            mode: RuntimeMode::Confined,
            settled_at: Default::default(),
            capacity: Capacity {
                logical_cpus: 2,
                vcpus: 2,
                memory_total_mib: 1024,
                memory_available_mib: 512,
                storage_total_bytes: 4096,
                storage_available_bytes: 2048,
                checkpoint_total_bytes: 1 << 40,
                checkpoint_free_bytes: 1 << 40,
                gpus: Vec::new(),
            },
        }),
    }
}

#[test]
fn test_route_tables_keep_backends_on_reachable_workers_and_reach_every_worker() -> Result {
    let mut store = testing::store()?;
    let spec: NetworkSpec = serde_json::from_value(serde_json::json!({
        "name": "app", "services": ["db:5432"]
    }))?;
    let network = store.create_private_network(RequestId::new(), Valid::create(spec)?)?;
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
        )?;
    }
    let private = [Capability::Execution, Capability::PrivateNetworks];
    let nodes = [
        node(caller_node, 7001, &private),
        node(reachable, 7002, &private),
        node(without_capability, 7003, &[Capability::Execution]),
        node(unrelated, 7004, &private),
    ];

    let table = RouteTable::compile(&store, &nodes, caller_node)?;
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
        RouteTable::compile(&store, &nodes, caller_node)?.digest()?,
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
        RouteTable::compile(&store, &moved, caller_node)?.digest()?,
        table.digest()?
    );

    let backend_table = RouteTable::compile(&store, &nodes, reachable)?;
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
