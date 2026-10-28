//! Durable local key activation. Controller authorization remains a separate step.

use std::{io, path::Path};

use cell_p2p::{Config, Identity, IdentityStore, PeerId};
use serde::{Deserialize, Serialize};

use super::{ACTIVATION_VERSION, denied};
use crate::{
    cluster::{self, Role, private_read, worker},
    domain::{ClusterId, NodeId},
};

/// Replace a stopped Cell role's profile after validating its retained identity
/// and admission cost. Failure preserves the previous profile and reservation.
pub fn configure_profile(root: &Path, profile: &Config) -> io::Result<cell_p2p::MemoryReservation> {
    let _node = worker::lock(root)?;
    let directory = root.join("peer");
    let _store = IdentityStore::open(&directory)?;
    let peer = Identity::load(&directory)?.peer_id();
    let identity = [
        root.join("cluster/identity.json"),
        root.join("cluster/bootstrap.json"),
    ]
    .into_iter()
    .find_map(|path| match cluster::present(&path) {
        Ok(true) => Some(Ok(path)),
        Ok(false) => None,
        Err(error) => Some(Err(error)),
    })
    .transpose()?;
    let (cluster, require_data) = if let Some(path) = identity {
        let identity: cluster::Identity = private_read(&path)?;
        (identity.info, false)
    } else if let Some((cluster, role)) = worker::pending_authority(root)? {
        (cluster, role == Role::Worker && peer_data_selected(root)?)
    } else {
        let member: worker::Membership = private_read(&root.join("membership.json"))?;
        let member = worker::load_membership_as(root, member.certificate.member.role)?;
        let data = member.certificate.member.role == Role::Worker && peer_data_selected(root)?;
        (member.cluster, data)
    };
    check_start(root, cluster.id, peer)?;
    let prepared = cluster::p2p::prepare_profile(profile, &cluster, peer, require_data)?;
    crate::host::atomic_json(&directory.join("config.json"), &prepared.config)?;
    Ok(prepared.memory)
}

fn peer_data_selected(root: &Path) -> io::Result<bool> {
    Ok(matches!(
        cluster::outbound::Connectivity::load(root)?,
        cluster::outbound::Connectivity::Libp2p
    ))
}

/// Local installation receipt. It grants no controller or operation authority.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Activation {
    /// Persistent activation intent and receipt format.
    pub version: u32,
    /// Retained enrolled cluster.
    pub cluster: ClusterId,
    /// Retained enrolled node.
    pub node: NodeId,
    /// Retained enrolled role.
    pub role: Role,
    /// Operator-selected identity that the new key replaces.
    pub expected: PeerId,
    /// Locally installed identity, which still requires controller binding.
    pub peer: PeerId,
}

/// Install an explicitly supplied key while the worker or proxy is stopped.
/// Repeating the same activation resumes an interrupted commit. Bind the new
/// identity with the controller before restarting normal operations.
pub fn activate(
    root: &Path,
    expected: PeerId,
    identity_directory: &Path,
    role: Role,
) -> io::Result<Activation> {
    let _node = worker::lock(root)?;
    let membership = worker::load_membership_as(root, role)?;
    let directory = root.join("peer");
    let mut store = IdentityStore::open(&directory)?;
    let current = Identity::load(&directory)?.peer_id();
    let replacement = Identity::load(identity_directory)?;
    let peer = replacement.peer_id();
    if peer == expected {
        return Err(denied("peer activation requires a different identity"));
    }
    let mut config: Config = private_read(&directory.join("config.json"))?;
    cluster::p2p::validate_profile(&mut config, &membership.cluster, peer, false)?;
    config.memory_reservation().map_err(io::Error::other)?;
    let desired = Activation {
        version: ACTIVATION_VERSION,
        cluster: membership.cluster.id,
        node: membership.certificate.member.node,
        role,
        expected,
        peer,
    };
    let path = root.join("peer-activation.json");
    let retained = if cluster::present(&path)? {
        Some(private_read::<Activation>(&path)?)
    } else {
        None
    };
    if let Some(previous) = &retained {
        if previous.version != ACTIVATION_VERSION
            || previous.cluster != desired.cluster
            || previous.node != desired.node
            || previous.role != role
        {
            return Err(denied(
                "peer activation belongs to another node, role, cluster, or format",
            ));
        }
        if previous != &desired && previous.peer != current {
            return Err(denied(
                "resume the pending peer activation before choosing another key",
            ));
        }
    }
    if current == peer {
        if retained.as_ref() != Some(&desired) {
            return Err(denied(
                "installed peer key has no matching activation receipt",
            ));
        }
    } else if current != expected {
        return Err(denied(
            "retained peer key differs from the expected identity",
        ));
    }
    // Persist intent before replacing the single identity file. Startup rejects
    // the old key while this intent is pending. A retry accepts only this pair.
    crate::host::atomic_json(&path, &desired)?;
    store.replace(expected, &replacement)?;
    Ok(desired)
}

pub(in crate::cluster) fn check_start(
    root: &Path,
    cluster: ClusterId,
    peer: PeerId,
) -> io::Result<()> {
    let path = root.join("peer-activation.json");
    if cluster::present(&path)? {
        let activation: Activation = private_read(&path)?;
        if activation.version != ACTIVATION_VERSION
            || activation.cluster != cluster
            || activation.peer != peer
        {
            return Err(denied(
                "finish the retained peer activation before starting networking",
            ));
        }
    }
    Ok(())
}
