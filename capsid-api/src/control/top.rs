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
    InstanceId, NodeId,
    cluster::Role,
    top::{Gpus, Held, Top, Worker},
};

pub(crate) struct Get;

impl Request for Get {
    type Reply = Top;

    fn run(self, context: Context<'_>) -> Result<Top> {
        let nodes = worker_inventory(context.root, context.store)?
            .map_or_else(Vec::new, |(_, nodes)| nodes);
        let mut gpus: BTreeMap<InstanceId, Gpus> = BTreeMap::new();
        let reported = nodes.iter().filter_map(|node| node.report.as_ref());
        for gpu in reported.flat_map(|report| &report.capacity.gpus) {
            if let Some(holder) = gpu.holder {
                let used = gpu.used.unwrap_or_default();
                gpus.entry(holder).or_default().add(&Gpus {
                    count: 1,
                    busy_percent: used.busy_percent,
                    memory_mib: used.memory_mib,
                });
            }
        }

        let mut groups = context
            .store
            .resident_groups(&gpus, context.wall, Instant::now())?;
        let mut held: BTreeMap<NodeId, Held> = BTreeMap::new();
        for group in &groups {
            for (node, part) in &group.workers {
                held.entry(*node).or_default().add(part);
            }
        }

        // A project's token sees the workers that its sandboxes are on.
        let every = context.store.home().is_none();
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
                    memory_sizes_mib: capacity.memory_sizes_mib,
                    memory_granted_mib: capacity.memory_granted_mib,
                    gpus: capacity.gpus.len(),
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
