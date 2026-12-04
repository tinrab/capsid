pub mod agent;
pub(crate) mod attachments;
mod backend;
pub mod connectivity;
mod control_addresses;
pub(crate) mod controllers;
mod credential_recovery;
mod delivery;
mod dispatch;
pub(crate) mod egress_authority;
pub(crate) mod guest_calls;
pub(crate) mod ingress;
mod membership;
mod p2p;
pub mod peers;
mod polling;
pub(crate) mod private_services;
pub mod proxy;
pub(crate) mod registry;
pub(crate) mod secret_environment;
pub(crate) mod sessions;
mod transport;
pub(crate) mod workspaces;

use std::{
    fs::{self, File},
    net::SocketAddr,
    path::Path,
};

pub use attachments::direct::delegated::Delegator;
use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_identity::{ControlTransport, Identity, Info, private_read};
use capsid_model::{
    ClusterId, NodeId, RequestId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_store::Authority;
pub(crate) use control_addresses::protected_addresses;
pub use controllers::join_controller;
pub use credential_recovery::{
    PendingRequest, RecoveryCertificate, RecoveryRequest, recover, recovery_request,
};
pub(crate) use dispatch::{
    ConfigurePeer, placement_candidates, require_online_worker, require_worker, restore_candidates,
    worker_inventory,
};
pub use membership::{join, probe, renew};
pub(crate) use p2p::{
    connect_destination, install_peer_profile, normalize_peer_profile, peer_memory_reservation,
};
use serde::{Deserialize, Serialize};
pub use sessions::{Availability, Node};
pub use transport::Service;
pub(crate) use transport::control_destination;

use crate::error::{Error, Result};

const BODY_LIMIT: usize = 32 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub(crate) cluster: Info,

    pub(crate) role: Role,

    pub(crate) expires_at: UnixMillis,

    pub(crate) token: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InitRequest {
    pub endpoint: Endpoint,

    #[serde(default)]
    pub libp2p: Option<capsid_p2p::Config>,

    #[serde(default)]
    pub control_transport: ControlTransport,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_listen: Option<SocketAddr>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenRequest {
    pub role: Role,

    pub ttl_seconds: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Enrollment {
    cluster: ClusterId,
    node: NodeId,
    role: Role,
    token: String,
    #[serde(with = "capsid_protocol::encoding")]
    csr: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Renewal {
    request_id: RequestId,
    #[serde(with = "capsid_protocol::encoding")]
    csr: Vec<u8>,
}

fn digest(bytes: &[u8]) -> String {
    ContentDigest::of(bytes).hex().to_owned()
}

fn present(path: &Path) -> Result<bool> {
    Ok(fs::symlink_metadata(path).ignore_not_found()?.is_some())
}

pub(crate) fn check_standalone(root: &Path) -> Result<()> {
    if capsid_store::cluster_worker(root)?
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
pub(crate) mod testing;

#[cfg(test)]
mod tests;
