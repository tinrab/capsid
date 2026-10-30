//! Cluster bootstrap, worker enrollment, and renewable authenticated identities.

use crate::versions;
use std::{
    fs::{self, File},
    io::{self, Read},
    net::SocketAddr,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    str::FromStr,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use crate::domain::{ClusterId, NodeId, RequestId};

pub mod agent;
pub(crate) mod attachments;
pub mod connectivity;
pub(crate) mod controllers;
mod dispatch;
pub(crate) mod egress;
mod execution;
pub(crate) mod ingress;
pub(crate) mod ledgers;
mod p2p;
pub mod peers;
mod pki;
pub(crate) mod private_services;
mod protection;
pub mod proxy;
mod recovery;
mod registry;
pub(crate) mod secret_environment;
pub(crate) mod sessions;
#[cfg(test)]
mod tests;
mod transport;
mod worker;
pub(crate) mod workspaces;
pub use sessions::{Availability, Node};

pub use controllers::join_controller;
pub(crate) use dispatch::placement_candidates;
pub(crate) use dispatch::require_job_worker;
pub(crate) use dispatch::require_secret_worker;
pub(crate) use dispatch::worker_inventory;
pub(crate) use dispatch::{Request as ControlRequest, execute as execute_control, require_worker};
pub(crate) use p2p::connect_destination;
pub(crate) use p2p::{
    configure as install_peer_profile, memory_reservation as peer_memory_reservation,
    normalize_profile as normalize_peer_profile,
};
pub(crate) use protection::protected_addresses;
pub use recovery::{RecoveryCertificate, RecoveryRequest, recover, recovery_request};
pub use transport::Service;
pub use worker::{join, probe, renew};

const BODY_LIMIT: usize = 32 * 1024;
const CERT_SECONDS: i64 = 24 * 60 * 60;

/// Explicit management endpoint on an operator-provided private network.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "SocketAddr", into = "SocketAddr")]
pub struct Endpoint(SocketAddr);

impl TryFrom<SocketAddr> for Endpoint {
    type Error = io::Error;
    fn try_from(value: SocketAddr) -> io::Result<Self> {
        let private = match value.ip() {
            std::net::IpAddr::V4(ip) => ip.is_loopback() || ip.is_private(),
            std::net::IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local(),
        };
        if !private || value.port() == 0 {
            return Err(io::Error::other(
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
    type Err = io::Error;
    fn from_str(value: &str) -> io::Result<Self> {
        value
            .parse::<SocketAddr>()
            .map_err(io::Error::other)?
            .try_into()
    }
}

/// Role authorized by one enrollment credential.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Execution worker. Does not grant controller administration.
    Worker,
    /// Traffic proxy. Cannot enroll through the worker join command.
    Proxy,
    /// Standby or leading controller holding a replica of controller state.
    Controller,
}
impl FromStr for Role {
    type Err = io::Error;
    fn from_str(value: &str) -> io::Result<Self> {
        match value {
            "worker" => Ok(Self::Worker),
            "proxy" => Ok(Self::Proxy),
            "controller" => Ok(Self::Controller),
            _ => Err(io::Error::other(
                "role must be worker, proxy, or controller",
            )),
        }
    }
}

/// Selected controller connection, independent of enabling peer data networking.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlTransport {
    /// Connect to the pinned private TLS endpoint.
    #[default]
    Tcp,
    /// Connect to the pinned controller PeerId and retain inner TLS.
    Libp2p,
}

impl FromStr for ControlTransport {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        match value {
            "tcp" => Ok(Self::Tcp),
            "libp2p" => Ok(Self::Libp2p),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "control transport must be tcp or libp2p",
            )),
        }
    }
}

/// Public identity and bootstrap trust information for one cluster.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Info {
    /// Retained trust record format.
    pub version: u32,
    /// Durable cluster authority identity.
    pub id: ClusterId,
    /// Pinned public CA certificate, with no private key.
    pub ca_certificate: String,
    /// Selected control connection; failed connections never switch transports.
    pub control_transport: ControlTransport,
    /// Optional pinned controller PeerId, enabling peer networking independently of control.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub libp2p: Option<cell_p2p::PeerId>,
    /// Every controller's private TLS management address, tried in order
    /// until one answers; only the leader serves nodes, and a follower names it.
    pub controllers: Vec<Endpoint>,
    #[serde(skip)]
    pub(crate) peer_directory: Option<PathBuf>,
}

impl Info {
    /// Capture the selected controller destination without transport fallback.
    pub fn control_destination(&self, target: Endpoint) -> io::Result<crate::node::Destination> {
        self.validate()?;
        match self.control_transport {
            ControlTransport::Tcp => Ok(crate::node::Destination::Tcp {
                endpoint: target.into(),
            }),
            ControlTransport::Libp2p => Ok(crate::node::Destination::Libp2p {
                peer: self
                    .libp2p
                    .ok_or_else(|| io::Error::other("controller PeerId is missing"))?,
            }),
        }
    }

    /// The controller a node tries first.
    pub fn primary(&self) -> io::Result<Endpoint> {
        self.controllers
            .first()
            .copied()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no controller is known"))
    }

    fn validate(&self) -> io::Result<()> {
        if self.version != versions::STATE
            || self.controllers.is_empty()
            || self.control_transport == ControlTransport::Libp2p && self.libp2p.is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unsupported cluster trust record or missing controller PeerId",
            ));
        }
        Ok(())
    }

    pub(crate) fn with_local_peer(mut self, root: &Path) -> io::Result<Self> {
        self.validate()?;
        self.peer_directory = self.libp2p.map(|_| p2p::local_directory(root));
        Ok(self)
    }

    /// Whether both records name the same cluster authority, whichever
    /// controller issued them.
    fn same_authority(&self, other: &Self) -> bool {
        self.version == other.version
            && self.id == other.id
            && self.ca_certificate == other.ca_certificate
            && self.control_transport == other.control_transport
    }
}

/// Secret single-use enrollment file. Never include it in diagnostic output.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    /// Public cluster identity and pinned trust root.
    pub cluster: Info,
    /// Role this credential can enroll.
    pub role: Role,
    /// Server-enforced Unix expiration time, in seconds.
    pub expires_at: i64,
    /// Random bearer secret. Stored only as a digest by the controller.
    pub token: String,
}

/// Bootstrap input accepted only through the protected administrator API.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InitRequest {
    /// Private endpoint to bind and advertise.
    pub endpoint: Endpoint,
    /// Explicit host peer profile. Initialize its persistent identity only when requested.
    #[serde(default)]
    pub libp2p: Option<cell_p2p::Config>,
    /// Explicit controller transport, independent of the optional peer profile.
    #[serde(default)]
    pub control_transport: ControlTransport,
}

/// Request for a new short-lived enrollment credential.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenRequest {
    /// Credential role, independent of controller administrator access.
    pub role: Role,
    /// Lifetime from issuance, in seconds, bounded to 1..=3600.
    pub ttl_seconds: u32,
}

/// Public enrollment state, safe to print without private key material.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberInfo {
    /// Cluster this node belongs to.
    pub cluster: ClusterId,
    /// Stable worker identity.
    pub node: NodeId,
    /// Authorized node role.
    pub role: Role,
    /// Current certificate expiration time, in Unix seconds.
    pub expires_at: i64,
    /// Current certificate digest used for authorization.
    pub certificate_sha256: String,
}

#[derive(Clone, Serialize, Deserialize)]
struct Identity {
    info: Info,
    ca_key: String,
    /// This controller's node.
    node: NodeId,
    /// This controller's private TLS management address.
    endpoint: Endpoint,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Enrollment {
    cluster: ClusterId,
    node: NodeId,
    role: Role,
    token: String,
    csr: Vec<u8>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Renewal {
    request_id: RequestId,
    csr: Vec<u8>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Certificate {
    member: MemberInfo,
    certificate: String,
}

fn now() -> io::Result<i64> {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_secs(),
    )
    .map_err(io::Error::other)
}
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(crate) fn private_read<T: DeserializeOwned>(path: &Path) -> io::Result<T> {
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
        || metadata.len() > 64 * 1024
    {
        return Err(io::Error::other(
            "credential must be an owned private bounded regular file",
        ));
    }
    let mut bytes = Vec::new();
    file.take(64 * 1024 + 1).read_to_end(&mut bytes)?;
    serde_json::from_slice(&bytes).map_err(|_| io::Error::other("invalid credential file"))
}

fn present(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Prevent a joined or partially enrolling worker from becoming an unrelated controller.
pub(crate) fn check_standalone(root: &Path) -> io::Result<()> {
    if crate::store::cluster_worker(root).map_err(io::Error::other)?
        || present(&root.join("membership.json"))?
        || present(&root.join("enrollment.pending.json"))?
    {
        return Err(io::Error::other(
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
) -> io::Result<Identity> {
    if control_transport == ControlTransport::Libp2p && !p2p::configured(root)? {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "libp2p control requires a peer profile",
        ));
    }
    let directory = root.join("cluster");
    crate::supervisor::private_directory(&directory)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join("bootstrap.lock"))?;
    lock.try_lock().map_err(|_| {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            "cluster bootstrap is already in progress; retry its original endpoint",
        )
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
            return Err(io::Error::other(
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
            return Err(io::Error::other(
                "cluster registry exists without its retained signing identity",
            ));
        }
        let mut identity = pki::bootstrap(node, endpoint)?;
        identity.info.control_transport = control_transport;
        if p2p::configured(root)? {
            identity.info.libp2p = Some(cell_p2p::Identity::load(&root.join("peer"))?.peer_id());
        }
        crate::host::atomic_json(&pending, &identity)?;
        identity
    };
    identity.info.validate()?;
    if identity.node != node
        || identity.endpoint != endpoint
        || identity.info.control_transport != control_transport
    {
        return Err(io::Error::other(
            "resume bootstrap with its original node, endpoint, and control transport",
        ));
    }
    registry::Registry::initialize(&directory, &identity)?;
    crate::host::atomic_json(&committed, &identity)?;
    fs::remove_file(pending)?;
    File::open(directory)?.sync_all()?;
    Ok(identity)
}
