pub mod agent;
pub mod attachments;
pub mod controllers;
mod delivery;
pub mod enrolled;
mod dispatch;
pub mod egress_authority;
pub mod ingress_server;
mod polling;
pub mod private_services;
pub mod secret_environment;
mod transport;
pub mod workspaces;

use std::{
    fs::{self, File},
    net::SocketAddr,
    path::Path,
};

use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_identity::{ControlTransport, Identity, Info, private_read};
use capsid_model::{
    ClusterId, NodeId, RequestId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_authority::Authority;
pub use controllers::join_controller;
pub use capsid_membership::credential_recovery::{PendingRequest, recover, recovery_request};
pub use dispatch::ConfigurePeer;
pub use capsid_membership::{join, probe, renew};
pub use capsid_membership::p2p::{install_peer_profile, normalize_peer_profile, peer_memory_reservation};
use serde::{Deserialize, Serialize};
pub use transport::Service;

use capsid_cluster_protocol::{Grant, present};
use capsid_cluster_registry as registry;
use capsid_membership::p2p;
use capsid_error::{Error, Result};

pub fn check_standalone(root: &Path) -> Result<()> {
    if capsid_worker_journal::cluster_worker(root)?
        || present(&root.membership())?
        || present(&root.enrollment_pending())?
    {
        return Err(Error::conflict(
            "state is enrolled or enrolling as a cluster worker; standalone daemon startup is forbidden",
        ));
    }
    Ok(())
}

fn initialize(
    root: &Path,
    authority: &Authority,
    node: NodeId,
    endpoint: Endpoint,
    control_transport: ControlTransport,
) -> Result<Identity> {
    if control_transport == ControlTransport::Libp2p && !p2p::configured(root)? {
        return Err(Error::invalid("libp2p control requires a peer profile"));
    }

    let directory = root.cluster_directory();
    capsid_host::private_directory(&directory)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.cluster_bootstrap_lock())?;
    lock.try_lock().map_err(|_| {
        Error::busy("cluster bootstrap is already in progress; retry its original endpoint")
    })?;
    let committed = root.cluster_identity();
    let pending = root.cluster_bootstrap();
    if present(&committed)? {
        let identity = Identity::load(root)?;
        if identity.node != node
            || identity.endpoint != endpoint
            || identity.info.control_transport != control_transport
        {
            return Err(Error::conflict(
                "cluster already belongs to a different node, endpoint, or control transport",
            ));
        }

        // A joining controller has no registry until the leader sends it.
        registry::Registry::initialize(authority, &identity)?;
        return Ok(identity);
    }

    let identity = if present(&pending)? {
        private_read::<Identity>(&pending)?
    } else {
        if registry::Registry::initialized(root)? {
            return Err(Error::conflict(
                "cluster registry exists without its retained signing identity",
            ));
        }

        let mut identity = capsid_identity::bootstrap(node, endpoint, UnixMillis::now())?;
        identity.info.control_transport = control_transport;
        if p2p::configured(root)? {
            identity.info.libp2p =
                Some(capsid_p2p::Identity::load(&root.peer_directory())?.peer_id());
        }

        capsid_host::atomic_json(&pending, &identity)?;
        identity
    };
    identity.info.validate()?;
    if identity.node != node
        || identity.endpoint != endpoint
        || identity.info.control_transport != control_transport
    {
        return Err(Error::conflict(
            "resume bootstrap with its original node, endpoint, and control transport",
        ));
    }

    registry::Registry::initialize(authority, &identity)?;
    capsid_host::atomic_json(&committed, &identity)?;
    fs::remove_file(pending)?;
    capsid_host::sync_directory(directory)?;
    Ok(identity)
}

#[cfg(test)]
pub mod testing;

#[cfg(test)]
mod tests;
