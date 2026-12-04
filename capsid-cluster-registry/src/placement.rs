use std::path::Path;

use capsid_cluster_protocol::sessions::Node;
use capsid_error::{Error, Result};
use capsid_identity::Identity;
use capsid_model::{NodeId, cluster::Labels};
use capsid_placement::{
    self as placement, Candidate,
    node::{Capability, Report},
};
use capsid_store::ControllerStore;

use crate::{Registry, accepted_epoch};

// The capability gate for work aimed at one worker; it may be offline.
pub fn require_worker(
    store: &ControllerStore,
    root: &Path,
    node: NodeId,
    required: &[Capability],
) -> Result<Report> {
    Registry::load(store, root)?.require_worker(node, required)
}

// The capability gate for work that needs the worker online now.
pub fn require_online_worker(
    store: &ControllerStore,
    root: &Path,
    node: NodeId,
    required: &[Capability],
) -> Result<Report> {
    Registry::load(store, root)?.require_online_worker(node, required)
}

pub fn worker_inventory(store: &ControllerStore, root: &Path) -> Result<Option<(u64, Vec<Node>)>> {
    let Some(identity) = Identity::load_if_present(root)? else {
        return Ok(None);
    };
    let registry = Registry::open(&store.authority(), identity)?;
    let epoch = accepted_epoch(&registry.connection)?;
    let nodes = registry.nodes(epoch, capsid_host::boot_time()?.ms)?;
    Ok(Some((epoch.get(), nodes)))
}

pub fn placement_candidates(
    store: &ControllerStore,
    root: &Path,
    labels: &Labels,
) -> Result<Vec<Candidate>> {
    let (_, nodes) = worker_inventory(store, root)?.ok_or_else(|| {
        Error::busy("cluster placement requires capsid cluster init and an enrolled online worker")
    })?;
    Ok(nodes
        .into_iter()
        .filter_map(|node| {
            if !node.serves(&[]) {
                return None;
            }

            let report = node.report?;
            placement::labels_match(labels, &report).then_some(Candidate {
                node: node.id,
                report,
            })
        })
        .collect())
}

// The placement candidates that can restore a checkpoint with this manifest.
pub fn restore_candidates(
    store: &ControllerStore,
    root: &Path,
    labels: &Labels,
    manifest: &capsid_model::checkpoint::Manifest,
) -> Result<Vec<Candidate>> {
    Ok(placement_candidates(store, root, labels)?
        .into_iter()
        .filter(|candidate| {
            candidate.report.has(Capability::Execution)
                && candidate.report.restore.as_ref() == Some(&manifest.compatibility)
        })
        .collect())
}

pub fn require_private_worker(store: &ControllerStore, root: &Path, node: NodeId) -> Result<()> {
    let denied = || {
        Error::denied(
            "private worker requires online private-service capability and direct ingress",
        )
    };
    let report = require_online_worker(store, root, node, &[Capability::PrivateNetworks])
        .map_err(|error| denied().with_source(error))?;
    if !report.serves_private_networks() {
        return Err(denied());
    }
    Ok(())
}
