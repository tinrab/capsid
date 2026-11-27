use std::{
    fs,
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

use cell_host::{IgnoreNotFound, StateLayout};
use cell_model::{
    ClusterId, NodeId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
    versions,
};
use serde::{Deserialize, Serialize};

use crate::{
    credentials::private_read,
    digest::PeerDigest,
    error::{Error, Result},
};

pub const CERT_TTL: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlTransport {
    #[default]
    Tcp,

    Libp2p,
}

impl FromStr for ControlTransport {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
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
    pub peer_directory: Option<PathBuf>,
}

impl Info {
    pub fn primary(&self) -> Result<Endpoint> {
        self.controllers
            .first()
            .copied()
            .ok_or_else(|| Error::invalid("no controller is known"))
    }

    pub fn validate(&self) -> Result<()> {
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

    pub fn same_authority(&self, other: &Self) -> bool {
        self.version == other.version
            && self.id == other.id
            && self.ca_certificate == other.ca_certificate
            && self.control_transport == other.control_transport
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberInfo {
    pub cluster: ClusterId,

    pub node: NodeId,

    pub role: Role,

    pub expires_at: UnixMillis,

    pub certificate_sha256: PeerDigest,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Identity {
    pub info: Info,
    pub ca_key: String,

    pub node: NodeId,

    pub endpoint: Endpoint,
}

impl Identity {
    pub fn load(root: &Path) -> Result<Self> {
        let identity: Self = private_read(&root.cluster_identity())?;
        identity.info.validate()?;
        Ok(identity)
    }

    pub fn load_if_present(root: &Path) -> Result<Option<Self>> {
        if fs::symlink_metadata(root.cluster_identity())
            .ignore_not_found()?
            .is_none()
        {
            return Ok(None);
        }
        Self::load(root).map(Some)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Certificate {
    pub member: MemberInfo,
    pub certificate: String,
}
