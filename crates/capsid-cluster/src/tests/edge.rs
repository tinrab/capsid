use std::collections::BTreeSet;

use capsid_cluster_protocol::sessions::Node;
use capsid_core::testing::Result;
use capsid_model::{
    ApiKeyId, NodeId, ProjectId, RequestId, Valid,
    cluster::Labels,
    edge::{ApiKey, Entrance, KeyGrant, RouteSpec},
    time::UnixMillis,
};
use capsid_store::testing;

use crate::{edge::Share, tests::private_routes::node};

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
    node.marks.labels = Labels::from_pairs([(key.to_owned(), value.to_owned())])?;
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
    store.allow_edge(edge)?;
    store.allow_edge(plain)?;
    assert_eq!(keys(&store, edge)?, Some(1));
    assert_eq!(keys(&store, plain)?, None);
    store.deny_edge(edge)?;
    assert_eq!(keys(&store, edge)?, None);
    Ok(())
}
