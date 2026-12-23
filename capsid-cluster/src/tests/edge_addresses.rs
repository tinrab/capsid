use std::collections::BTreeSet;

use capsid_cluster_protocol::sessions::{Availability, Node};
use capsid_core::testing::Result;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{
    NodeId, RequestId, Valid,
    drain::{Blocker, DrainRequest},
    edge::addresses::{AddressState, AddressStatus, BgpPassword, PutAddressRequest, SharedAddress},
    time::UnixMillis,
};
use capsid_store::{ControllerStore, testing};

use crate::{
    edge::{
        Share, Shares,
        addresses::{AddressView, Credential, Order},
    },
    tests::edge::{label, serving},
};

const NOW: UnixMillis = UnixMillis::from_ms(1_000);

struct World {
    store: ControllerStore,

    keyring: Keyring,

    nodes: Vec<Node>,
}

impl World {
    // Edges that operators allowed and that run with `--edge-shared`.
    fn create(edges: u16) -> Result<Self> {
        let mut store = testing::store()?;
        let keyring = testing::keyring(&mut store)?;
        let mut nodes: Vec<Node> = (0..edges)
            .map(|index| serving(NodeId::new(), 7000 + index))
            .collect();
        nodes.sort_by_key(|node| node.id);
        for node in &mut nodes {
            store.allow_edge(node.id)?;
            if let Some(report) = &mut node.report {
                report.edge_addresses = Some(Default::default());
            }
        }
        Ok(Self {
            store,
            keyring,
            nodes,
        })
    }

    fn put(
        &mut self,
        name: &str,
        edges: serde_json::Value,
        password: Option<&str>,
    ) -> Result<SharedAddress> {
        let spec = serde_json::from_value(serde_json::json!({
            "address": "203.0.113.10",
            "edges": edges,
            "bgp": {"asn": 65512, "peers": [{"address": "gateway", "asn": 65512}]},
        }))?;
        let wanted = Valid::create(PutAddressRequest {
            spec,
            password: password.map(BgpPassword::create).transpose()?,
        })?;
        Ok(self
            .store
            .put_address(&self.keyring, &name.parse()?, wanted, NOW)?)
    }

    fn id(&self, edge: usize) -> NodeId {
        self.nodes[edge].id
    }

    fn label(&mut self, edge: usize, key: &str, value: &str) -> Result {
        label(&mut self.nodes[edge], key, value)
    }

    fn report(&mut self, edge: usize, address: &SharedAddress, status: AddressStatus) {
        if let Some(report) = &mut self.nodes[edge].report {
            report
                .edge_addresses
                .get_or_insert_default()
                .insert(address.id, status);
        }
    }

    // Every edge does as it was told, and keeps `connections` after it left.
    fn obey(&mut self, address: &SharedAddress, connections: u64) -> Result {
        for edge in 0..self.nodes.len() {
            let orders = self.orders(edge)?;
            let Some(order) = orders.iter().find(|order| order.id == address.id) else {
                continue;
            };
            let state = if order.leave {
                AddressState::Left
            } else {
                AddressState::Announced
            };
            let links = [
                format!("10.8.0.{}/24", edge + 1).parse()?,
                "172.17.0.1/16".parse()?,
            ];
            self.report(
                edge,
                address,
                AddressStatus {
                    passes_to: order.passes_to,
                    links: links.into(),
                    connections,
                    ..AddressStatus::new(state, None)
                },
            );
        }
        Ok(())
    }

    fn drain(&mut self, edge: usize, draining: bool) -> Result {
        let (node, request_id) = (self.id(edge), RequestId::new());
        if draining {
            let request = DrainRequest {
                request_id,
                timeout_ms: 60_000,
            };
            self.store.drain_node(node, Valid::create(request)?, NOW)?;
        } else {
            self.store.resume_node(node, request_id, NOW)?;
        }
        Ok(())
    }

    fn view(&self) -> Result<AddressView<'_>> {
        Ok(AddressView::create(
            &self.store,
            &self.nodes,
            &BTreeSet::new(),
        )?)
    }

    fn orders(&self, edge: usize) -> Result<Vec<Order>> {
        Ok(self
            .view()?
            .orders(&self.store, &self.keyring, self.id(edge))?)
    }

    fn order(&self, edge: usize) -> Result<Order> {
        Ok(self.orders(edge)?.pop().ok_or("no order")?)
    }

    fn leaves(&self, edge: usize) -> Result<bool> {
        Ok(self.order(edge)?.leave)
    }
}

#[test]
fn test_labels_give_an_address_to_edges_that_may_have_it() -> Result {
    let mut world = World::create(3)?;
    let address = world.put("web", serde_json::json!({"site": "ams"}), Some("hunter2"))?;
    world.label(0, "site", "ams")?;
    world.label(1, "site", "ams")?;
    world.label(2, "site", "nyc")?;
    let password = Credential::Password(BgpPassword::create("hunter2")?);
    assert_eq!(world.order(0)?.credential, password);
    assert_eq!(world.orders(2)?, []);

    let sealed = Keyring::default();
    let orders = world.view()?.orders(&world.store, &sealed, world.id(0))?;
    assert_eq!(orders[0].credential, Credential::Sealed);

    // The host's operator hasn't agreed, and then the cluster's hasn't.
    if let Some(report) = &mut world.nodes[0].report {
        report.edge_addresses = None;
    }
    assert_eq!(world.orders(0)?, []);
    let reason = |world: &World, edge: usize| -> Result<Option<String>> {
        let inspection = world.view()?.inspect(&address);
        Ok(inspection
            .edges
            .get(&world.id(edge))
            .and_then(|status| status.reason.clone()))
    };
    assert!(reason(&world, 0)?.is_some_and(|reason| reason.contains("--edge-shared")));
    assert!(reason(&world, 2)?.is_none());
    world.nodes[1].availability = Availability::Offline;
    assert!(reason(&world, 1)?.is_some_and(|reason| reason.contains("offline")));
    world.nodes[1].availability = Availability::Online;
    world.store.deny_edge(world.id(1))?;
    assert_eq!(world.orders(1)?, []);
    assert_eq!(reason(&world, 1)?, None);
    Ok(())
}

#[test]
fn test_two_records_cannot_give_an_edge_the_same_address() -> Result {
    let mut world = World::create(2)?;
    world.label(0, "site", "ams")?;
    world.label(1, "site", "nyc")?;
    world.put("ams", serde_json::json!({"site": "ams"}), None)?;
    world.put("nyc", serde_json::json!({"site": "nyc"}), None)?;
    assert_eq!(world.order(0)?.refused, None);
    assert_eq!(world.orders(1)?.len(), 1);

    world.put("nyc", serde_json::json!({}), None)?;
    let refused: Vec<_> = world
        .orders(0)?
        .into_iter()
        .filter_map(|order| order.refused)
        .collect();
    assert_eq!(refused.len(), 2);
    assert!(refused[0].starts_with("nyc has the same address"));
    assert_eq!(world.order(1)?.refused, None);
    Ok(())
}

#[test]
fn test_an_edge_leaves_once_the_others_know_whose_packets_they_get() -> Result {
    let mut world = World::create(3)?;
    let address = world.put("web", serde_json::json!({}), None)?;
    world.obey(&address, 5)?;
    assert_eq!(world.order(0)?.passes_to, None);
    let others = world.order(0)?.others;
    assert_eq!(others.len(), 2);
    assert_eq!(others[&world.id(1)], ["10.8.0.2".parse()?].into());

    world.drain(1, true)?;
    assert!(!world.leaves(1)?);
    assert_eq!(world.order(0)?.passes_to, Some(world.id(1)));
    assert_eq!(world.order(2)?.passes_to, Some(world.id(1)));
    world.obey(&address, 5)?;
    assert!(world.leaves(1)?);
    world.obey(&address, 5)?;
    let blockers = world.view()?.blockers(world.id(1));
    assert!(matches!(
        blockers.as_slice(),
        [Blocker::Edge {
            connections: 5,
            alone: false,
            ..
        }]
    ));

    // The next one waits for the connections of the first.
    world.drain(0, true)?;
    world.obey(&address, 5)?;
    assert_eq!(world.order(0)?.passes_to, Some(world.id(1)));
    assert!(!world.leaves(0)?);
    world.obey(&address, 0)?;
    assert!(world.view()?.blockers(world.id(1)).is_empty());
    assert_eq!(world.order(2)?.passes_to, Some(world.id(0)));
    world.obey(&address, 0)?;
    assert!(world.leaves(0)? && world.leaves(1)?);

    world.drain(0, false)?;
    world.drain(1, false)?;
    world.obey(&address, 0)?;
    assert!(!world.leaves(0)? && !world.leaves(1)?);
    Ok(())
}

#[test]
fn test_the_only_edge_keeps_its_address() -> Result {
    let mut world = World::create(2)?;
    let address = world.put("web", serde_json::json!({}), None)?;
    world.obey(&address, 1)?;
    // Of two, each passes to the other whatever happens.
    assert_eq!(world.order(0)?.passes_to, Some(world.id(1)));
    assert_eq!(world.order(1)?.passes_to, Some(world.id(0)));
    world.drain(0, true)?;
    world.obey(&address, 1)?;
    assert!(world.leaves(0)?);
    world.obey(&address, 1)?;

    // The other one dies, so the first comes back although it is drained.
    world.nodes[1].availability = Availability::Offline;
    assert!(!world.leaves(0)?);
    world.obey(&address, 1)?;
    let blockers = world.view()?.blockers(world.id(0));
    assert!(matches!(
        blockers.as_slice(),
        [Blocker::Edge { alone: true, .. }]
    ));
    Ok(())
}

#[test]
fn test_an_edge_keeps_its_password_while_the_keyring_is_sealed() -> Result {
    let mut world = World::create(1)?;
    world.put("web", serde_json::json!({}), Some("hunter2"))?;
    let share = |keyring: &Keyring| {
        Share::compile(
            &world.store,
            keyring,
            &world.nodes,
            &BTreeSet::new(),
            world.id(0),
            NOW,
        )
    };
    let held = |shares: &Shares| {
        let share = shares.current();
        let serving = share.serving.as_ref()?;
        Some(serving.addresses.first()?.credential.clone())
    };
    let root = tempfile::tempdir()?;
    let shares = Shares::open(StateRoot::new(root.path()))?;
    shares.replace(share(&Keyring::default())?)?;
    assert_eq!(held(&shares), Some(Credential::Sealed));
    shares.replace(share(&world.keyring)?)?;
    shares.replace(share(&Keyring::default())?)?;
    let password = Credential::Password(BgpPassword::create("hunter2")?);
    assert_eq!(held(&shares), Some(password));
    Ok(())
}
