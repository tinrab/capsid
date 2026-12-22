use std::{fs, io::Write as _, path::Path};

use capsid_core::{IgnoreNotFound as _, files::atomic_write};
use capsid_error::{Error, Result};
use capsid_model::{NodeId, versions};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::install::{layout::HOST_RECORD, unit::Setup};

// What `capsid install` did on a host: the release it made current, and
// the unit it wrote for what the host runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HostRecord {
    pub schema_version: u32,

    pub version: String,

    pub setup: Setup,

    pub unit_digest: ContentDigest,

    // The node a worker is in its cluster; a controller tells its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,
}

impl HostRecord {
    pub(crate) fn create(version: &str, setup: &Setup, node: Option<NodeId>) -> Self {
        Self {
            schema_version: versions::HOST_RECORD,
            version: version.to_owned(),
            setup: setup.clone(),
            unit_digest: ContentDigest::of(setup.unit().as_bytes()),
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
