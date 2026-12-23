use std::{fs, time::Duration};

use capsid_core::{IgnoreNotFound, named_enum};
use capsid_host::StateRoot;
use capsid_model::{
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

pub const CERT_TTL: Duration = Duration::from_hours(24);

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub enum ControlTransport {
        #[default]
        Tcp = "tcp",
        Libp2p = "libp2p",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Info {
    pub schema_version: u32,

    pub id: ClusterId,

    pub ca_certificate: String,

    pub control_transport: ControlTransport,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub libp2p: Option<capsid_p2p::PeerId>,

    pub controllers: Vec<Endpoint>,
}

impl Info {
    pub fn primary(&self) -> Result<Endpoint> {
        self.controllers.first().copied().ok_or_else(|| {
            Error::invalid("the cluster has no address; open it with `capsid cluster init`")
        })
    }

    pub fn validate(&self) -> Result<()> {
        if self.schema_version != versions::STATE_RECORD
            || self.control_transport == ControlTransport::Libp2p && self.libp2p.is_none()
        {
            return Err(Error::invalid(
                "unsupported cluster trust record or missing controller PeerId",
            ));
        }
        Ok(())
    }

    pub fn same_authority(&self, other: &Self) -> bool {
        self.schema_version == other.schema_version
            && self.id == other.id
            && self.ca_certificate == other.ca_certificate
            && self.control_transport == other.control_transport
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberInfo {
    pub cluster: ClusterId,

    pub node: NodeId,

    pub role: Role,

    pub expires_at: UnixMillis,

    pub certificate_sha256: PeerDigest,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub info: Info,

    pub ca_key: String,

    pub node: NodeId,

    // Where other hosts reach this controller; `None` until the cluster is
    // opened to them.
    pub endpoint: Option<Endpoint>,
}

impl Identity {
    pub fn load(root: &StateRoot) -> Result<Self> {
        let identity: Self = private_read(&root.cluster().identity())?;
        identity.info.validate()?;
        Ok(identity)
    }

    pub fn load_if_present(root: &StateRoot) -> Result<Option<Self>> {
        if fs::symlink_metadata(root.cluster().identity())
            .ignore_not_found()?
            .is_none()
        {
            return Ok(None);
        }
        Self::load(root).map(Some)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Certificate {
    pub member: MemberInfo,

    pub certificate: String,
}
