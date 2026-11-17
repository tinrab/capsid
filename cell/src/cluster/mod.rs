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
mod peer_digest;
pub mod peers;
mod pki;
mod polling;
pub(crate) mod private_services;
pub mod proxy;
mod registry;
pub(crate) mod secret_environment;
pub(crate) mod sessions;
mod transport;
pub(crate) mod workspaces;

use std::{
    fs::{self, File},
    net::{IpAddr, SocketAddr},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    str::FromStr,
    time::{SystemTime, UNIX_EPOCH},
};

use cell_model::{ClusterId, NodeId, RequestId};
use cell_protocol::read_bounded;
pub(crate) use control_addresses::protected_addresses;
pub use controllers::{Status as ControllerStatus, join_controller};
pub use credential_recovery::{
    PendingRequest, RecoveryCertificate, RecoveryRequest, recover, recovery_request,
};
pub(crate) use dispatch::{
    Request as ControlRequest, execute as execute_control, placement_candidates,
    require_secret_worker, require_worker, worker_inventory,
};
pub use membership::{join, probe, renew};
pub(crate) use p2p::{
    configure as install_peer_profile, connect_destination,
    memory_reservation as peer_memory_reservation, normalize_profile as normalize_peer_profile,
};
pub use peer_digest::PeerDigest;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
pub use sessions::{Availability, Node};
use sha2::{Digest, Sha256};
pub use transport::Service;

use crate::{
    error::{Error, Result},
    host::{self, IgnoreNotFound, StateLayout},
    node::NodeAddress,
    store, versions,
};

const BODY_LIMIT: usize = 32 * 1024;
const CERT_SECONDS: i64 = 24 * 60 * 60;

const MAX_CREDENTIAL_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "SocketAddr", into = "SocketAddr")]
pub struct Endpoint(SocketAddr);

impl TryFrom<SocketAddr> for Endpoint {
    type Error = Error;

    fn try_from(value: SocketAddr) -> Result<Self, Error> {
        let private = match value.ip() {
            IpAddr::V4(ip) => ip.is_loopback() || ip.is_private(),
            IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local(),
        };
        if !private || value.port() == 0 {
            return Err(Error::invalid(
                "cluster endpoint requires an explicit private or loopback IP and nonzero port",
            ));
        }
        Ok(Self(value))
    }
}

impl From<Endpoint> for SocketAddr {
    fn from(value: Endpoint) -> Self {
        value.0
    }
}

impl FromStr for Endpoint {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        value
            .parse::<SocketAddr>()
            .map_err(|error| Error::invalid("invalid cluster endpoint").with_source(error))?
            .try_into()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Worker,

    Proxy,

    Controller,
}

impl FromStr for Role {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        match value {
            "worker" => Ok(Self::Worker),
            "proxy" => Ok(Self::Proxy),
            "controller" => Ok(Self::Controller),
            _ => Err(Error::invalid("role must be worker, proxy, or controller")),
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlTransport {
    #[default]
    Tcp,

    Libp2p,
}

impl FromStr for ControlTransport {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        match value {
            "tcp" => Ok(Self::Tcp),
            "libp2p" => Ok(Self::Libp2p),
            _ => Err(Error::invalid("control transport must be tcp or libp2p")),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Info {
    pub version: u32,

    pub id: ClusterId,

    pub ca_certificate: String,

    pub control_transport: ControlTransport,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub libp2p: Option<cell_p2p::PeerId>,

    pub controllers: Vec<Endpoint>,
    #[serde(skip)]
    pub(crate) peer_directory: Option<PathBuf>,
}

impl Info {
    pub fn control_destination(&self, target: Endpoint) -> Result<NodeAddress> {
        self.validate()?;
        match self.control_transport {
            ControlTransport::Tcp => Ok(NodeAddress::Tcp {
                endpoint: target.into(),
            }),
            ControlTransport::Libp2p => Ok(NodeAddress::Libp2p {
                peer: self
                    .libp2p
                    .ok_or_else(|| Error::internal("controller PeerId is missing"))?,
            }),
        }
    }

    pub fn primary(&self) -> Result<Endpoint> {
        self.controllers
            .first()
            .copied()
            .ok_or_else(|| Error::invalid("no controller is known"))
    }

    fn validate(&self) -> Result<()> {
        if self.version != versions::STATE_RECORD
            || self.controllers.is_empty()
            || self.control_transport == ControlTransport::Libp2p && self.libp2p.is_none()
        {
            return Err(Error::invalid(
                "unsupported cluster trust record or missing controller PeerId",
            ));
        }
        Ok(())
    }

    pub(crate) fn with_local_peer(mut self, root: &Path) -> Result<Self> {
        self.validate()?;
        self.peer_directory = self.libp2p.map(|_| p2p::local_directory(root));
        Ok(self)
    }

    fn same_authority(&self, other: &Self) -> bool {
        self.version == other.version
            && self.id == other.id
            && self.ca_certificate == other.ca_certificate
            && self.control_transport == other.control_transport
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub cluster: Info,

    pub role: Role,

    pub expires_at: i64,

    pub token: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InitRequest {
    pub endpoint: Endpoint,

    #[serde(default)]
    pub libp2p: Option<cell_p2p::Config>,

    #[serde(default)]
    pub control_transport: ControlTransport,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenRequest {
    pub role: Role,

    pub ttl_seconds: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberInfo {
    pub cluster: ClusterId,

    pub node: NodeId,

    pub role: Role,

    pub expires_at: i64,

    pub certificate_sha256: PeerDigest,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Identity {
    info: Info,
    ca_key: String,

    node: NodeId,

    endpoint: Endpoint,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Enrollment {
    cluster: ClusterId,
    node: NodeId,
    role: Role,
    token: String,
    csr: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Renewal {
    request_id: RequestId,
    csr: Vec<u8>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Certificate {
    member: MemberInfo,
    certificate: String,
}

fn now() -> Result<i64> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| {
            Error::internal("system clock is before the Unix epoch").with_source(error)
        })?;
    i64::try_from(elapsed.as_secs())
        .map_err(|error| Error::internal("system clock is out of range").with_source(error))
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(crate) fn private_read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let fd = rustix::fs::open(
        path,
        rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK,
        rustix::fs::Mode::empty(),
    )?;
    let file = File::from(fd);
    let metadata = file.metadata()?;
    if !metadata.is_file()
        || metadata.uid() != rustix::process::geteuid().as_raw()
        || metadata.permissions().mode() & 0o077 != 0
        || metadata.len() > MAX_CREDENTIAL_BYTES
    {
        return Err(Error::denied(
            "credential must be an owned private bounded regular file",
        ));
    }

    let bytes = read_bounded(file, MAX_CREDENTIAL_BYTES)?;
    serde_json::from_slice(&bytes)
        .map_err(|error| Error::invalid("invalid credential file").with_source(error))
}

fn present(path: &Path) -> Result<bool> {
    Ok(fs::symlink_metadata(path).ignore_not_found()?.is_some())
}

pub(crate) fn check_standalone(root: &Path) -> Result<()> {
    if store::cluster_worker(root)?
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
    node: NodeId,
    endpoint: Endpoint,
    control_transport: ControlTransport,
) -> Result<Identity> {
    if control_transport == ControlTransport::Libp2p && !p2p::configured(root)? {
        return Err(Error::invalid("libp2p control requires a peer profile"));
    }

    let directory = root.join("cluster");
    host::private_directory(&directory)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join("bootstrap.lock"))?;
    lock.try_lock().map_err(|_| {
        Error::busy("cluster bootstrap is already in progress; retry its original endpoint")
    })?;
    let committed = directory.join("identity.json");
    let pending = directory.join("bootstrap.json");
    if present(&committed)? {
        let identity: Identity = private_read(&committed)?;
        identity.info.validate()?;
        if identity.node != node
            || identity.endpoint != endpoint
            || identity.info.control_transport != control_transport
        {
            return Err(Error::conflict(
                "cluster already belongs to a different node, endpoint, or control transport",
            ));
        }

        // A joining controller has no registry until the leader sends it.
        registry::Registry::initialize(&directory, &identity)?;
        return Ok(identity);
    }

    let identity = if present(&pending)? {
        private_read::<Identity>(&pending)?
    } else {
        if registry::Registry::initialized(&directory)? {
            return Err(Error::conflict(
                "cluster registry exists without its retained signing identity",
            ));
        }

        let mut identity = pki::bootstrap(node, endpoint, now()?)?;
        identity.info.control_transport = control_transport;
        if p2p::configured(root)? {
            identity.info.libp2p = Some(cell_p2p::Identity::load(&root.join("peer"))?.peer_id());
        }

        host::atomic_json(&pending, &identity)?;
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

    registry::Registry::initialize(&directory, &identity)?;
    host::atomic_json(&committed, &identity)?;
    fs::remove_file(pending)?;
    host::sync_directory(directory)?;
    Ok(identity)
}

#[cfg(test)]
mod testing;

#[cfg(test)]
mod tests;
