use std::path::Path;

use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_model::cluster::Endpoint;
use serde::{Deserialize, Serialize};

use crate::error::Result;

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
    pub fn load(root: &Path) -> Result<Self> {
        Ok(capsid_identity::private_read(&root.worker_connectivity())
            .ignore_not_found()?
            .unwrap_or(Self::ControlOnly))
    }

    pub(crate) fn ingress(self) -> bool {
        !matches!(self, Self::ControlOnly)
    }
}
