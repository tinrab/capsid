use std::path::Path;

use capsid_host::StateLayout;
use capsid_identity::private_read;
use capsid_model::{ClusterId, NodeId, cluster::Role, versions};
use capsid_p2p::{Config, Identity, IdentityStore, PeerId};
use serde::{Deserialize, Serialize};

use capsid_identity::Connectivity;
use crate::cluster::{self, membership, p2p::PeerTraffic};
use capsid_error::{Error, Result};

pub fn configure_profile(root: &Path, profile: &Config) -> Result<capsid_p2p::MemoryReservation> {
    let _node = membership::lock(root)?;
    let directory = root.peer_directory();
    let _store = IdentityStore::open(&directory)?;
    let peer = Identity::load(&directory)?.peer_id();
    let identity = [root.cluster_identity(), root.cluster_bootstrap()]
        .into_iter()
        .find_map(|path| match capsid_cluster_protocol::present(&path) {
            Ok(true) => Some(Ok(path)),
            Ok(false) => None,
            Err(error) => Some(Err(error)),
        })
        .transpose()?;
    let (cluster, traffic) = if let Some(path) = identity {
        let identity: capsid_identity::Identity = private_read(&path)?;
        (identity.info, PeerTraffic::Control)
    } else if let Some((cluster, role)) = membership::pending_authority(root)? {
        (cluster, peer_traffic(root, role)?)
    } else {
        let member: capsid_identity::Membership = private_read(&root.membership())?;
        let role = member.certificate.member.role;
        let member = membership::load_membership(root, role)?;
        (member.cluster, peer_traffic(root, role)?)
    };
    check_start(root, cluster.id, peer)?;
    let prepared = cluster::p2p::prepare_profile(profile, &cluster, peer, traffic)?;
    capsid_host::atomic_json(&directory.join("config.json"), &prepared.config)?;
    Ok(prepared.memory)
}

fn peer_traffic(root: &Path, role: Role) -> Result<PeerTraffic> {
    if role == Role::Worker && matches!(Connectivity::load(root)?, Connectivity::Libp2p) {
        Ok(PeerTraffic::Data)
    } else {
        Ok(PeerTraffic::Control)
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Activation {
    pub(crate) version: u32,

    pub(crate) cluster: ClusterId,

    pub(crate) node: NodeId,

    pub(crate) role: Role,

    pub(crate) expected: PeerId,

    pub(crate) peer: PeerId,
}

pub fn activate(
    root: &Path,
    expected: PeerId,
    identity_directory: &Path,
    role: Role,
) -> Result<Activation> {
    let _node = membership::lock(root)?;
    let membership = membership::load_membership(root, role)?;
    let directory = root.peer_directory();
    let mut store = IdentityStore::open(&directory)?;
    let current = Identity::load(&directory)?.peer_id();
    let replacement = Identity::load(identity_directory)?;
    let peer = replacement.peer_id();
    if peer == expected {
        return Err(Error::denied(
            "peer activation requires a different identity",
        ));
    }

    let mut config: Config = private_read(&directory.join("config.json"))?;
    cluster::p2p::resolve_peer_profile(
        &mut config,
        &membership.cluster,
        peer,
        PeerTraffic::Control,
    )?;
    config.memory_reservation()?;
    let desired = Activation {
        version: versions::STATE_RECORD,
        cluster: membership.cluster.id,
        node: membership.certificate.member.node,
        role,
        expected,
        peer,
    };
    let path = root.join("peer-activation.json");
    let retained = if capsid_cluster_protocol::present(&path)? {
        Some(private_read::<Activation>(&path)?)
    } else {
        None
    };
    if let Some(previous) = &retained {
        if previous.version != versions::STATE_RECORD
            || previous.cluster != desired.cluster
            || previous.node != desired.node
            || previous.role != role
        {
            return Err(Error::denied(
                "peer activation belongs to another node, role, cluster, or format",
            ));
        }
        if previous != &desired && previous.peer != current {
            return Err(Error::denied(
                "resume the pending peer activation before choosing another key",
            ));
        }
    }

    if current == peer {
        if retained.as_ref() != Some(&desired) {
            return Err(Error::denied(
                "installed peer key has no matching activation receipt",
            ));
        }
    } else if current != expected {
        return Err(Error::denied(
            "retained peer key differs from the expected identity",
        ));
    }

    // Persist intent before replacing the single identity file. Startup rejects
    // the old key while this intent is pending. A retry accepts only this pair.
    capsid_host::atomic_json(&path, &desired)?;
    store.replace(expected, &replacement)?;
    Ok(desired)
}

pub(crate) fn check_start(root: &Path, cluster: ClusterId, peer: PeerId) -> Result<()> {
    let path = root.join("peer-activation.json");
    if capsid_cluster_protocol::present(&path)? {
        let activation: Activation = private_read(&path)?;
        if activation.version != versions::STATE_RECORD
            || activation.cluster != cluster
            || activation.peer != peer
        {
            return Err(Error::denied(
                "finish the retained peer activation before starting networking",
            ));
        }
    }
    Ok(())
}
