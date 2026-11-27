use std::path::Path;

use cell_host::StateLayout;
use cell_model::{Category, cluster::Endpoint};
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
        match super::private_read(&root.worker_connectivity()) {
            Err(error) if error.category() == Category::NotFound => Ok(Self::ControlOnly),
            result => result,
        }
    }

    pub(crate) fn ingress(self) -> bool {
        !matches!(self, Self::ControlOnly)
    }
}
