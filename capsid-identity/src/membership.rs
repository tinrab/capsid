use capsid_core::IgnoreNotFound;
use capsid_host::StateRoot;
use capsid_model::{NodeId, cluster::Endpoint};
use serde::{Deserialize, Serialize};

use crate::{
    cluster::{Certificate, Info},
    credentials::private_read,
    error::Result,
    tls::Credentials,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Membership {
    pub cluster: Info,

    pub key: String,

    pub certificate: Certificate,
}

impl Membership {
    pub fn node(&self) -> NodeId {
        self.certificate.member.node
    }

    pub fn credentials(&self) -> Credentials<'_> {
        Credentials {
            certificate: &self.certificate.certificate,
            key: &self.key,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "target",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Connectivity {
    #[default]
    ControlOnly,

    Direct(Endpoint),

    Libp2p,
}

impl Connectivity {
    pub fn load(root: &StateRoot) -> Result<Self> {
        Ok(private_read(&root.worker_connectivity())
            .ignore_not_found()?
            .unwrap_or(Self::ControlOnly))
    }

    pub fn ingress(self) -> bool {
        !matches!(self, Self::ControlOnly)
    }
}
