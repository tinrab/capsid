use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
};

use capsid_cluster_protocol::sessions::Node;
use capsid_cluster_registry::{Registry, placement::worker_inventory};
use capsid_core::Category;
use capsid_error::Result;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{
    Name, NodeId, SharedAddressId,
    drain::{Blocker, Mode},
    edge::addresses::{
        AddressInspection, AddressSpec, AddressState, AddressStatus, BgpPassword, SharedAddress,
    },
};
use capsid_store::ControllerStore;
use ipnet::IpNet;
use serde::{Deserialize, Serialize};

use crate::edge;

// What an edge does with one shared address.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Order {
    pub id: SharedAddressId,

    pub name: Name,

    pub spec: AddressSpec,

    #[serde(default, skip_serializing_if = "Credential::is_none")]
    pub credential: Credential,

    // Why the edge doesn't take the address at all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,

    // Gives the address up, and lets its connections end.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub leave: bool,

    // The edge that gets the packets of connections this one doesn't know.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passes_to: Option<NodeId>,

    // The other edges with the address, by what they call themselves on links
    // that they seem to have in common with this one.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub others: BTreeMap<NodeId, BTreeSet<IpAddr>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Credential {
    #[default]
    None,

    Password(BgpPassword),

    // The leader's keyring is sealed, so the edge goes on with what it has.
    Sealed,
}

impl Credential {
    fn is_none(&self) -> bool {
        *self == Self::None
    }

    fn open(store: &ControllerStore, keyring: &Keyring, address: &SharedAddress) -> Result<Self> {
        if !address.has_password {
            return Ok(Self::None);
        }

        match store.bgp_password(keyring, address.id) {
            Ok(password) => Ok(password.map_or(Self::None, Self::Password)),
            Err(error) if error.category() == Category::Busy => Ok(Self::Sealed),
            Err(error) => Err(error.into()),
        }
    }
}

// What the workers last reported, for a look at the shared addresses.
#[derive(Default)]
pub struct Reported {
    nodes: Vec<Node>,
    controllers: BTreeSet<NodeId>,
}

impl Reported {
    pub fn load(root: &StateRoot, store: &ControllerStore) -> Result<Self> {
        let Some((_, nodes)) = worker_inventory(root, store)? else {
            return Ok(Self::default());
        };
        Ok(Self {
            nodes,
            controllers: Registry::load(root, store)?.controller_nodes()?,
        })
    }

    pub fn addresses(&self, store: &ControllerStore) -> Result<AddressView<'_>> {
        AddressView::create(store, &self.nodes, &self.controllers)
    }
}

// The shared addresses, the edges that their records select, and what those
// say of them.
pub struct AddressView<'a> {
    addresses: Vec<SharedAddress>,
    edges: Vec<Edge<'a>>,
    draining: BTreeSet<NodeId>,
}

struct Edge<'a> {
    node: &'a Node,

    // Heard from lately, or on its way to a new leader.
    present: bool,
}

impl Edge<'_> {
    fn selected(&self, address: &SharedAddress) -> bool {
        let wanted = &address.spec.edges;
        wanted.is_empty()
            || self
                .node
                .report
                .as_ref()
                .and_then(|report| report.scheduling.as_ref())
                .is_some_and(|scheduling| scheduling.labels.contains(wanted))
    }

    // Started with `--edge-shared`, and here to take an order.
    fn takes_orders(&self) -> bool {
        self.present
            && self
                .node
                .report
                .as_ref()
                .is_some_and(|report| report.edge_addresses.is_some())
    }

    fn status(&self, address: SharedAddressId) -> Option<&AddressStatus> {
        self.node
            .report
            .as_ref()?
            .edge_addresses
            .as_ref()?
            .get(&address)
            .filter(|_| self.present)
    }
}

impl<'a> AddressView<'a> {
    pub(crate) fn create(
        store: &ControllerStore,
        nodes: &'a [Node],
        controllers: &BTreeSet<NodeId>,
    ) -> Result<Self> {
        let addresses = store.list_addresses()?;
        if addresses.is_empty() {
            return Ok(Self {
                addresses,
                edges: Vec::new(),
                draining: BTreeSet::new(),
            });
        }

        let serving = edge::serving_nodes(store, nodes, controllers)?;
        let allowed = store.edge_nodes()?;
        let edges = nodes
            .iter()
            .filter(|node| node.reported(&[]))
            .filter(|node| {
                node.report
                    .as_ref()
                    .is_some_and(|report| report.edge.is_some())
            })
            .filter(|node| allowed.contains(&node.id) || controllers.contains(&node.id))
            .map(|node| Edge {
                node,
                present: serving.contains(&node.id),
            })
            .collect();
        let draining = store
            .list_node_policies()?
            .into_iter()
            .filter(|policy| matches!(policy.mode, Mode::Draining { .. }))
            .map(|policy| policy.node)
            .collect();
        Ok(Self {
            addresses,
            edges,
            draining,
        })
    }

    pub(crate) fn orders(
        &self,
        store: &ControllerStore,
        keyring: &Keyring,
        node: NodeId,
    ) -> Result<Vec<Order>> {
        let Some(edge) = self
            .edges
            .iter()
            .find(|edge| edge.node.id == node && edge.takes_orders())
        else {
            return Ok(Vec::new());
        };
        self.addresses
            .iter()
            .filter(|address| edge.selected(address))
            .map(|address| {
                let mut order = Order {
                    id: address.id,
                    name: address.name.clone(),
                    spec: address.spec.clone(),
                    credential: Credential::open(store, keyring, address)?,
                    refused: self.conflict(edge, address),
                    leave: false,
                    passes_to: None,
                    others: BTreeMap::new(),
                };
                if order.refused.is_none() {
                    let members = self.members(address);
                    let leaving = self.leaving(address, &members);
                    order.leave = self.leaves(edge, address, &members, leaving);
                    order.passes_to = passes_to(node, &members, leaving);
                    order.others = others(edge, address, &members);
                }
                Ok(order)
            })
            .collect()
    }

    // Two records that give one edge the same address, with different peers,
    // can't both hold.
    fn conflict(&self, edge: &Edge<'_>, address: &SharedAddress) -> Option<String> {
        let others: Vec<_> = self
            .addresses
            .iter()
            .filter(|other| other.id != address.id)
            .filter(|other| other.spec.address == address.spec.address && edge.selected(other))
            .map(|other| other.name.as_str())
            .collect();
        (!others.is_empty()).then(|| {
            format!(
                "{} has the same address and selects this edge too",
                others.join(", ")
            )
        })
    }

    // The edges that a record gives its address to.
    fn members(&self, address: &SharedAddress) -> Vec<&Edge<'a>> {
        self.edges
            .iter()
            .filter(|edge| edge.takes_orders() && edge.selected(address))
            .filter(|edge| self.conflict(edge, address).is_none())
            .collect()
    }

    // Edges leave one at a time, since the others pass packets on to one edge.
    // One that left and still has connections comes before those that have yet
    // to leave.
    fn leaving(&self, address: &SharedAddress, members: &[&Edge<'a>]) -> Option<NodeId> {
        members
            .iter()
            .filter(|edge| self.draining.contains(&edge.node.id))
            .filter_map(|edge| {
                let (left, connections) = match edge.status(address.id) {
                    Some(status) => (status.state == AddressState::Left, status.connections),
                    None => (false, 0),
                };
                (!left || connections > 0).then_some((!left, edge.node.id))
            })
            .min()
            .map(|(_, node)| node)
    }

    fn leaves(
        &self,
        edge: &Edge<'_>,
        address: &SharedAddress,
        members: &[&Edge<'a>],
        leaving: Option<NodeId>,
    ) -> bool {
        let node = edge.node.id;
        if !self.draining.contains(&node) || !self.served_without(node, address) {
            return false;
        }

        if edge
            .status(address.id)
            .is_some_and(|status| status.state == AddressState::Left)
        {
            return true;
        }

        // The others first learn whose packets they get.
        leaving == Some(node)
            && members
                .iter()
                .filter(|other| other.node.id != node)
                .all(|other| {
                    other
                        .status(address.id)
                        .is_some_and(|status| status.passes_to == Some(node))
                })
    }

    // Whether another edge, of any record with this address, goes on serving
    // it.
    fn served_without(&self, node: NodeId, address: &SharedAddress) -> bool {
        self.addresses
            .iter()
            .filter(|other| other.spec.address == address.spec.address)
            .any(|other| {
                self.members(other).iter().any(|edge| {
                    edge.node.id != node
                        && !self.draining.contains(&edge.node.id)
                        && edge.status(other.id).is_some_and(AddressStatus::serves)
                })
            })
    }

    pub fn inspect(&self, address: &SharedAddress) -> AddressInspection {
        let edges = self
            .edges
            .iter()
            .filter(|edge| edge.selected(address))
            .map(|edge| {
                let status = edge.status(address.id).cloned().unwrap_or_else(|| {
                    let reason = if !edge.present {
                        "the worker is offline"
                    } else if !edge.takes_orders() {
                        "the worker runs without --edge-shared"
                    } else {
                        "the edge has yet to get the address"
                    };
                    AddressStatus::new(AddressState::Withdrawn, Some(reason.to_owned()))
                });
                (edge.node.id, status)
            })
            .collect();
        AddressInspection {
            address: address.clone(),
            edges,
        }
    }

    pub fn inspections(&self) -> Vec<AddressInspection> {
        self.addresses
            .iter()
            .map(|address| self.inspect(address))
            .collect()
    }

    // What keeps a drain of `node` waiting.
    pub fn blockers(&self, node: NodeId) -> Vec<Blocker> {
        let Some(edge) = self
            .edges
            .iter()
            .find(|edge| edge.node.id == node && edge.takes_orders())
        else {
            return Vec::new();
        };
        self.addresses
            .iter()
            .filter_map(|address| {
                let status = edge.status(address.id)?;
                let connections = status.connections;
                let left = status.state == AddressState::Left;
                let alone = !left && status.serves() && !self.served_without(node, address);
                let reason = if alone {
                    "no other edge has the address; start one, or stop this host and lose its connections"
                } else if left || !status.serves() {
                    if connections == 0 {
                        return None;
                    }
                    "its clients are still connected"
                } else {
                    match self.leaving(address, &self.members(address)) {
                        Some(first) if first != node => "another edge is leaving first",
                        _ => "the other edges have yet to take over",
                    }
                };
                Some(Blocker::Edge {
                    address: address.name.clone(),
                    connections,
                    alone,
                    reason: reason.to_owned(),
                })
            })
            .collect()
    }
}

// With two edges, each passes to the other whatever happens, which also covers
// connections that move when an edge comes back.
fn passes_to(node: NodeId, members: &[&Edge<'_>], leaving: Option<NodeId>) -> Option<NodeId> {
    if let Some(leaving) = leaving.filter(|leaving| *leaving != node) {
        return Some(leaving);
    }

    match members {
        [first, second] if first.node.id == node => Some(second.node.id),
        [first, second] if second.node.id == node => Some(first.node.id),
        _ => None,
    }
}

// Hosts also have networks of their own, such as a container bridge, which have
// the same address on each.
fn others(
    edge: &Edge<'_>,
    address: &SharedAddress,
    members: &[&Edge<'_>],
) -> BTreeMap<NodeId, BTreeSet<IpAddr>> {
    let Some(own) = edge.status(address.id).map(|status| &status.links) else {
        return BTreeMap::new();
    };
    members
        .iter()
        .filter(|other| other.node.id != edge.node.id)
        .filter_map(|other| {
            let theirs = &other.status(address.id)?.links;
            let common: BTreeSet<_> = theirs
                .iter()
                .map(IpNet::addr)
                .filter(|theirs| {
                    own.iter()
                        .any(|own| own.contains(theirs) && own.addr() != *theirs)
                })
                .collect();
            (!common.is_empty()).then_some((other.node.id, common))
        })
        .collect()
}
