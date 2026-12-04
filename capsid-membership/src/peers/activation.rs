use std::path::Path;

use capsid_error::{Error, Result};
use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_identity::{Connectivity, Membership, private_read};
use capsid_model::{ClusterId, NodeId, cluster::Role, versions};
use capsid_p2p::{Config, Identity, IdentityStore, MemoryReservation, PeerId};
use serde::{Deserialize, Serialize};

use crate::{
    load_membership, lock,
    p2p::{self, PeerTraffic},
    pending_authority,
};

pub fn configure_profile(root: &Path, profile: &Config) -> Result<MemoryReservation> {
    let _node = lock(root)?;
    let directory = root.peer();
    let _store = IdentityStore::open(&directory)?;
    let peer = Identity::load(&directory)?.peer_id();
    let (cluster, traffic) = if let Some(cluster) = p2p::controller_trust(root)? {
        (cluster, PeerTraffic::Control)
    } else if let Some((cluster, role)) = pending_authority(root)? {
        (cluster, peer_traffic(root, role)?)
    } else {
        // The role names which membership to load, so read it before validating.
        let role = private_read::<Membership>(&root.membership())?
            .certificate
            .member
            .role;
        let member = load_membership(root, role)?;
        (member.cluster, peer_traffic(root, role)?)
    };
    check_activation(root, cluster.id, peer)?;
    let prepared = p2p::prepare_profile(profile, &cluster, peer, traffic)?;
    capsid_host::atomic_json(&root.peer_config(), &prepared.config)?;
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
    pub version: u32,

    pub cluster: ClusterId,

    pub node: NodeId,

    pub role: Role,

    pub expected: PeerId,

    pub peer: PeerId,
}

pub fn activate(
    root: &Path,
    expected: PeerId,
    identity_directory: &Path,
    role: Role,
) -> Result<Activation> {
    let _node = lock(root)?;
    let membership = load_membership(root, role)?;
    let directory = root.peer();
    let mut store = IdentityStore::open(&directory)?;
    let current = Identity::load(&directory)?.peer_id();
    let replacement = Identity::load(identity_directory)?;
    let peer = replacement.peer_id();
    if peer == expected {
        return Err(Error::denied(
            "peer activation requires a different identity",
        ));
    }

    let mut config: Config = private_read(&root.peer_config())?;
    p2p::resolve_peer_profile(&mut config, &membership.cluster, peer, PeerTraffic::Control)?;
    config.memory_reservation()?;
    let desired = Activation {
        version: versions::STATE_RECORD,
        cluster: membership.cluster.id,
        node: membership.certificate.member.node,
        role,
        expected,
        peer,
    };
    let path = root.peer_activation();
    let retained = private_read::<Activation>(&path).ignore_not_found()?;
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

pub(crate) fn check_activation(root: &Path, cluster: ClusterId, peer: PeerId) -> Result<()> {
    let retained = private_read::<Activation>(&root.peer_activation()).ignore_not_found()?;
    if let Some(activation) = retained
        && (activation.version != versions::STATE_RECORD
            || activation.cluster != cluster
            || activation.peer != peer)
    {
        return Err(Error::denied(
            "finish the retained peer activation before starting networking",
        ));
    }
    Ok(())
}
