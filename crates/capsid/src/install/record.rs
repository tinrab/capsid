use std::{fs, io::Write as _, path::Path};

use capsid_core::{IgnoreNotFound as _, files::atomic_write};
use capsid_error::{Error, Result};
use capsid_host::HOST_RECORD;
use capsid_model::{NodeId, versions};
use serde::{Deserialize, Serialize};

use crate::install::unit::Setup;

// What `capsid install` did on a host: the release it made current, and what
// the unit it wrote runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HostRecord {
    pub(crate) schema_version: u32,

    pub(crate) version: String,

    pub(crate) setup: Setup,

    // The node a worker is in its cluster; a controller tells its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) node: Option<NodeId>,
}

impl HostRecord {
    pub(crate) fn create(version: &str, setup: &Setup, node: Option<NodeId>) -> Self {
        Self {
            schema_version: versions::HOST_RECORD,
            version: version.to_owned(),
            setup: setup.clone(),
            node,
        }
    }

    pub(crate) fn parse(bytes: &[u8]) -> Result<Self> {
        let record: Self = serde_json::from_slice(bytes)?;
        if record.schema_version != versions::HOST_RECORD {
            return Err(Error::unsupported(format!(
                "{HOST_RECORD} has schema {}, and this release reads {}",
                record.schema_version,
                versions::HOST_RECORD
            )));
        }
        Ok(record)
    }

    pub(crate) fn load() -> Result<Option<Self>> {
        fs::read(HOST_RECORD)
            .ignore_not_found()?
            .map(|bytes| Self::parse(&bytes))
            .transpose()
    }

    pub(crate) fn store(&self) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(self)?;
        atomic_write(Path::new(HOST_RECORD), |file| {
            file.write_all(&bytes)?;
            file.write_all(b"\n")
        })?;
        Ok(())
    }
}
