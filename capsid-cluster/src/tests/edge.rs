use std::{array, collections::BTreeSet, num::NonZeroU16, result};

use capsid_cluster_protocol::sessions::Node;
use capsid_core::testing::Result;
use capsid_model::{
    ApiKeyId, AttemptId, InstanceId, NodeId, ProjectId, RequestId, Valid,
    cluster::Labels,
    edge::{ApiKey, Entrance, Exposed, KeyGrant, RouteSpec, Table, TableKey},
    private_network::Endpoint,
    time::UnixMillis,
};
use capsid_placement::node::Scheduling;
use capsid_store::testing;

use crate::{
    edge::{Share, Shares, far_from, fit},
    private_calls::CallCounter,
    tests::private_routes::node,
};

const NOW: UnixMillis = UnixMillis::from_ms(1_000);

pub(crate) fn serving(id: NodeId, port: u16) -> Node {
    let mut node = node(id, port, &[]);
    if let Some(report) = &mut node.report {
        report.edge = Some(Entrance {
            port: 443,
            secure: true,
        });
    }
    node
}

pub(crate) fn label(node: &mut Node, key: &str, value: &str) -> Result {
    if let Some(report) = &mut node.report {
        report.scheduling = Some(Scheduling {
            labels: Labels::from_pairs([(key.to_owned(), value.to_owned())])?,
            taints: Default::default(),
            public_egress: false,
            overhead_mib: 0,
            public_egress_mib: 0,
            gpu_headroom_percent: 0,
        });
    }
    Ok(())
}

#[test]
fn test_only_workers_of_another_region_are_far() -> Result {
    let ids: [NodeId; 4] = array::from_fn(|_| NodeId::new());
    let mut nodes: Vec<Node> = ids.iter().map(|id| node(*id, 1, &[])).collect();
    let far = |nodes: &[Node], at: usize| far_from(nodes, ids[at], ids.into_iter());
    label(&mut nodes[1], "region", "eu")?;
    label(&mut nodes[2], "region", "eu")?;
    label(&mut nodes[3], "region", "us")?;
    assert_eq!(far(&nodes, 1), [ids[3]].into());
    assert_eq!(far(&nodes, 3), [ids[1], ids[2]].into());
    // It doesn't say where it is itself.
    assert!(far(&nodes, 0).is_empty());
    Ok(())
}

#[test]
fn test_only_an_allowed_worker_gets_the_routes_and_keys_of_every_project() -> Result {
    let mut store = testing::store()?;
    let keyring = testing::keyring(&mut store)?;
    let spec: RouteSpec = serde_json::from_value(serde_json::json!({
        "host": "web.example",
        "target": {"kind": "service", "service": "web", "port": 80},
    }))?;
    store.put_route(&"web".parse()?, Valid::create(spec)?, NOW)?;
    let key = ApiKey {
        id: ApiKeyId::new(),
        project: ProjectId::DEFAULT,
        name: "app".parse()?,
        grant: KeyGrant::default(),
        created_at: NOW,
    };
    store.create_api_key(RequestId::new(), &key, "00")?;

    let (edge, plain, controller) = (NodeId::new(), NodeId::new(), NodeId::new());
    let nodes = [
        serving(edge, 1),
        node(plain, 2, &[]),
        serving(controller, 3),
    ];
    let controllers = BTreeSet::from([controller]);
    let keys = |store: &_, at| -> Result<Option<usize>> {
        let share = Share::compile(store, &keyring, &nodes, &controllers, at, NOW)?;
        Ok(share.serving.map(|serving| serving.table.keys.len()))
    };
    // It says that it is one, which is not enough.
    assert_eq!(keys(&store, edge)?, None);
    assert_eq!(keys(&store, controller)?, Some(1));
    store.allow_edge(edge, true)?;
    store.allow_edge(plain, true)?;
    assert_eq!(keys(&store, edge)?, Some(1));
    assert_eq!(keys(&store, plain)?, None);
    store.allow_edge(edge, false)?;
    assert_eq!(keys(&store, edge)?, None);
    Ok(())
}

#[test]
fn test_a_share_outlives_its_process_and_counts_its_ports() -> Result {
    let root = tempfile::tempdir()?;
    let root = capsid_host::StateRoot::new(root.path());
    let backend = Endpoint {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        node: NodeId::new(),
    };
    let share = Share {
        serving: None,
        ports: vec![Exposed {
            backend,
            port: NonZeroU16::MIN,
            max_concurrency: 1,
        }],
        edges: [NodeId::new()].into(),
    };
    Shares::open(root.clone())?.replace(share.clone())?;
    assert_eq!(*Shares::open(root)?.current(), share);

    let calls = CallCounter::default();
    let active = |share: &Share| {
        calls
            .report(None, share)
            .active
            .get(&backend.attempt)
            .copied()
    };
    assert_eq!(active(&share), Some(0));
    let first = calls.open_from_edge(backend.attempt);
    let second = calls.open_from_edge(backend.attempt);
    assert_eq!((first.position(), second.position()), (1, 2));
    drop(first);
    assert_eq!(calls.open_from_edge(backend.attempt).position(), 2);
    // Without a route, it is done once its last request is.
    assert_eq!(active(&Share::default()), Some(1));
    drop(second);
    assert_eq!(active(&Share::default()), None);
    Ok(())
}

#[test]
fn test_a_table_that_is_too_large_loses_only_who_fills_it() -> Result {
    let key = |project, routes: usize| -> Result<TableKey> {
        Ok(TableKey {
            id: ApiKeyId::new(),
            project,
            name: "app".parse()?,
            grant: KeyGrant {
                routes: (0..routes)
                    .map(|index| format!("route-{index}").parse())
                    .collect::<result::Result<_, _>>()?,
                ..KeyGrant::default()
            },
        })
    };
    let (greedy, other) = (ProjectId::new(), ProjectId::new());
    let mut table = Table::default();
    for index in 0..50 {
        table.keys.insert(format!("a{index}"), key(greedy, 50)?);
    }
    table.keys.insert("b".to_owned(), key(other, 1)?);
    fit(&mut table, 10_000, Ok)?;
    assert_eq!(table.keys.keys().collect::<Vec<_>>(), ["b"]);
    Ok(())
}
