use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
    time::Instant,
};

use capsid_cluster_protocol::sessions::Availability;
use capsid_cluster_registry::placement::worker_inventory;
use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    NodeId,
    cluster::Role,
    top::{Held, Top, Worker},
};

pub(crate) struct Get;

impl Request for Get {
    type Reply = Top;

    fn run(self, context: Context<'_>) -> Result<Top> {
        let mut groups = context
            .store
            .resident_groups(Instant::now(), context.wall)?;
        let mut held: BTreeMap<NodeId, Held> = BTreeMap::new();
        for group in &groups {
            for (node, part) in &group.workers {
                held.entry(*node).or_default().add(part);
            }
        }

        // A project's token sees the workers that its sandboxes are on.
        let every = context.store.home().is_none();
        let nodes = worker_inventory(context.root, context.store)?
            .map_or_else(Vec::new, |(_, nodes)| nodes);
        let online: BTreeSet<NodeId> = nodes
            .iter()
            .filter(|node| node.availability == Availability::Online)
            .map(|node| node.id)
            .collect();
        let workers = nodes
            .into_iter()
            .filter(|node| {
                node.role == Role::Worker
                    && (held.contains_key(&node.id)
                        || every && node.availability != Availability::Revoked)
            })
            .filter_map(|node| {
                let capacity = node.report?.capacity;
                Some(Worker {
                    node: node.id,
                    online: online.contains(&node.id),
                    cores: capacity.logical_cpus,
                    vcpus: capacity.vcpus,
                    memory_mib: capacity.memory_total_mib,
                    held: held.get(&node.id).copied().unwrap_or_default(),
                })
            })
            .collect();
        for group in &mut groups {
            let (reachable, offline): (BTreeMap<_, _>, BTreeMap<_, _>) =
                mem::take(&mut group.workers)
                    .into_iter()
                    .partition(|(node, _)| online.contains(node));
            group.workers = reachable;
            group.offline = offline.values().map(Held::sandboxes).sum();
        }
        Ok(Top { workers, groups })
    }
}
