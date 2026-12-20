use std::collections::BTreeMap;

use capsid_cluster::Reported;
use capsid_cluster_protocol::sessions::Availability;
use capsid_cluster_registry::placement::worker_inventory;
use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    NodeId, cluster::Role, edge::addresses::AddressInspection, gpu::Gpu, time::UnixMillis,
};
use capsid_store::{Measures, Scope};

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

    // Whether each worker can be reached.
    pub workers: BTreeMap<NodeId, bool>,

    pub addresses: Vec<AddressInspection>,

    pub gpus: Vec<(NodeId, Gpu)>,

    // By the kinds asked for: how many wait, and since when the first does.
    pub gpu_waits: BTreeMap<String, (u64, UnixMillis)>,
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
        let gpus = nodes
            .into_iter()
            .filter_map(|node| Some((node.id, node.report?.capacity.gpus)))
            .flat_map(|(node, gpus)| gpus.into_iter().map(move |gpu| (node, gpu)))
            .collect();
        Ok(Gauges {
            measures: context.store.measures(Scope::All)?,
            workers,
            addresses: Reported::load(context.root, context.store)?
                .addresses(context.store)?
                .inspections(),
            gpus,
            gpu_waits: context.store.gpu_waits(context.wall),
        })
    }
}
