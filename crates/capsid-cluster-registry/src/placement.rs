use std::collections::BTreeMap;

use capsid_cluster_protocol::sessions::{Availability, FRESH_MS, Node};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    NodeId,
    certificate::EdgeTls,
    checkpoint::{Checkpoint, Manifest, State},
    cluster::{Labels, Role},
};
use capsid_placement::{
    Candidate,
    node::{Capability, Report},
};
use capsid_store::ControllerStore;

use crate::{Moment, Registry, accepted_epoch};

// The one gate for work that targets a worker: the node is an enrolled,
// unrevoked worker whose last report advertises every required capability.
// It may be offline.
pub fn require_worker(
    root: &StateRoot,
    store: &ControllerStore,
    node: NodeId,
    required: &[Capability],
) -> Result<Report> {
    let node = Registry::load(root, store)?
        .node(node, Moment::now()?)?
        .filter(|node| node.role == Role::Worker && node.availability != Availability::Revoked)
        .ok_or_else(|| Error::denied("target is not an enrolled active worker"))?;
    let report = node
        .report
        .ok_or_else(|| Error::denied("target worker has not reported its capabilities"))?;
    if let Some(missing) = required.iter().find(|capability| !report.has(**capability)) {
        return Err(Error::unsupported(format!(
            "target worker does not advertise the {missing:?} capability"
        )));
    }
    Ok(report)
}

// Like `require_worker`, for work that needs the worker online now.
pub fn require_online_worker(
    root: &StateRoot,
    store: &ControllerStore,
    node: NodeId,
    required: &[Capability],
) -> Result<Report> {
    let node = Registry::load(root, store)?
        .node(node, Moment::now()?)?
        .ok_or_else(|| Error::denied("target is not an enrolled active worker"))?;
    if !node.serves(required) {
        return Err(Error::busy(
            "worker is offline or does not advertise the capabilities this operation needs",
        ));
    }
    node.report
        .ok_or_else(|| Error::busy("worker has not reported its capabilities"))
}

pub fn worker_inventory(
    root: &StateRoot,
    store: &ControllerStore,
) -> Result<Option<(u64, Vec<Node>)>> {
    let Some(registry) = Registry::load_if_initialized(root, store)? else {
        return Ok(None);
    };
    let epoch = accepted_epoch(&registry.connection)?;
    let nodes = registry.list_nodes_in(epoch, Moment::now()?)?;
    Ok(Some((epoch.get(), nodes)))
}

// The labels of each node that programs may see.
pub fn shown_labels(nodes: &[Node]) -> BTreeMap<NodeId, Labels> {
    nodes
        .iter()
        .map(|node| (node.id, node.marks.labels.shown()))
        .collect()
}

// What the edges that may serve say about their TLS: whether they take ACME
// certificates, and the names they have certificates of their own for. An
// edge that went offline still counts, so its names aren't ordered while it
// restarts.
pub fn edge_tls(root: &StateRoot, store: &ControllerStore) -> Result<Vec<EdgeTls>> {
    let Some(registry) = Registry::load_if_initialized(root, store)? else {
        return Ok(Vec::new());
    };
    let mut allowed = store.list_edge_nodes()?;
    allowed.extend(registry.controller_nodes()?);
    let epoch = accepted_epoch(&registry.connection)?;
    Ok(registry
        .list_nodes_in(epoch, Moment::now()?)?
        .into_iter()
        .filter(|node| {
            allowed.contains(&node.id)
                && node.role == Role::Worker
                && node.availability != Availability::Revoked
        })
        .filter_map(|node| node.report?.edge_tls)
        .collect())
}

// The workers that may be given work now. One whose host goes down isn't among
// them, though it is online.
pub fn placement_candidates(root: &StateRoot, store: &ControllerStore) -> Result<Vec<Candidate>> {
    let (_, nodes) = worker_inventory(root, store)?
        .ok_or_else(|| Error::busy("the controller is starting; no worker can connect yet"))?;
    Ok(nodes
        .into_iter()
        .filter_map(|node| {
            if !node.serves(&[]) {
                return None;
            }

            Some(Candidate {
                node: node.id,
                marks: node.marks,
                report: node.report.filter(|report| report.leaving_ms.is_none())?,
            })
        })
        .collect())
}

// Whether a worker sent its last heartbeat in time. One that died a moment ago
// didn't, but counts as online until it has been silent for `LIVE_MS`.
pub fn heard_from(root: &StateRoot, store: &ControllerStore, node: NodeId) -> Result<bool> {
    Ok(worker_inventory(root, store)?.is_some_and(|(_, nodes)| {
        nodes
            .iter()
            .find(|listed| listed.id == node)
            .and_then(|listed| listed.observation_age_ms)
            .is_some_and(|age| age < FRESH_MS)
    }))
}

// The placement candidates that can restore a checkpoint with this manifest.
pub fn restore_candidates(
    root: &StateRoot,
    store: &ControllerStore,
    checkpoint: &Checkpoint,
    manifest: &Manifest,
) -> Result<Vec<Candidate>> {
    let copying = checkpoint.copy.as_ref().map(|copy| copy.node);
    let sealing = checkpoint.state == State::Sealing;
    // A worker that has the files, or has begun to copy them, needs no more room
    // for them.
    Ok(placement_candidates(root, store)?
        .into_iter()
        .filter(|candidate| {
            candidate.report.has(Capability::Execution)
                // Nobody else can read it before it is sealed.
                && (!sealing || candidate.node == checkpoint.holder)
                && (candidate.node == checkpoint.holder
                    || Some(candidate.node) == copying
                    || candidate.report.capacity.checkpoint_free_bytes >= manifest.size_bytes())
                && candidate.report.restore.iter().any(|own| {
                    if candidate.node == checkpoint.holder {
                        manifest.compatibility.outlasts_update_to(own)
                    } else {
                        manifest.compatibility == *own
                    }
                })
        })
        .collect())
}

pub fn require_private_worker(
    root: &StateRoot,
    store: &ControllerStore,
    node: NodeId,
) -> Result<()> {
    let denied = || {
        Error::denied(
            "private worker requires online private-service capability and direct ingress",
        )
    };
    let report = require_online_worker(root, store, node, &[Capability::PrivateNetworks])
        .map_err(|error| denied().with_source(error))?;
    if !report.serves_private_networks() {
        return Err(denied());
    }
    Ok(())
}
