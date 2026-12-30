use std::collections::BTreeMap;

use capsid_cluster::Reported;
use capsid_cluster_protocol::sessions::Availability;
use capsid_cluster_registry::placement::worker_inventory;
use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{NodeId, cluster::Role, edge::addresses::AddressInspection};
use capsid_placement::node::Capacity;
use capsid_store::{GpuWait, Measures, OffsiteStatus, Scope};

// What the selected project and those below it did and have.
pub(crate) struct Measure;

impl Request for Measure {
    type Reply = Measures;

    fn run(self, context: Context<'_>) -> Result<Measures> {
        let store = context.store;
        let scope = store.scope().project().map_or(Scope::All, Scope::Subtree);
        Ok(store.measures(scope)?)
    }
}

// What only an operator sees.
pub(crate) struct Gauges {
    pub measures: Measures,

    pub restore_held: bool,

    // Without a bucket for backups there is none.
    pub backups: Option<OffsiteStatus>,

    // Whether each worker can be reached.
    pub workers: BTreeMap<NodeId, bool>,

    // What each worker last reported.
    pub capacities: Vec<(NodeId, Capacity)>,

    pub addresses: Vec<AddressInspection>,

    // By the kinds of GPU asked for.
    pub gpu_waits: BTreeMap<String, GpuWait>,
}

pub(crate) struct MeasureCluster;

impl Request for MeasureCluster {
    type Reply = Gauges;

    fn run(self, context: Context<'_>) -> Result<Gauges> {
        let nodes = worker_inventory(context.root, context.store)?
            .map_or_else(Vec::new, |(_, nodes)| nodes);
        let workers = nodes
            .iter()
            .filter(|node| node.role == Role::Worker && node.availability != Availability::Revoked)
            .map(|node| (node.id, node.availability == Availability::Online))
            .collect();
        let capacities = nodes
            .into_iter()
            .filter_map(|node| Some((node.id, node.report?.capacity)))
            .collect();
        Ok(Gauges {
            measures: context.store.measures(Scope::All)?,
            restore_held: context.store.held_since()?.is_some(),
            backups: context.store.offsite_status()?,
            workers,
            capacities,
            addresses: Reported::load(context.root, context.store)?
                .addresses(context.store)?
                .inspections(),
            gpu_waits: context.store.gpu_waits(context.wall),
        })
    }
}
