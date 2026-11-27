use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use cell_model::{
    AttemptId, ProcessIdentity, WorkloadId,
    publication::{HttpInspection, PublicationTarget},
    time::{BootId, BootTime},
};
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    publication::routing::MAX_ROUTED_ATTEMPTS,
    versions,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Route {
    pub version: u32,
    pub generation: u64,
    pub targets: Vec<PublicationTarget>,
}

impl Route {
    pub(crate) fn valid(&self) -> bool {
        if self.version != versions::STATE_RECORD || self.targets.len() > MAX_ROUTED_ATTEMPTS {
            return false;
        }

        let mut attempts = BTreeSet::new();
        let mut instances = BTreeSet::new();
        self.targets
            .iter()
            .all(|target| attempts.insert(target.attempt) && instances.insert(target.instance))
    }

    pub(crate) fn follows(&self, previous: Option<&Self>) -> bool {
        self.version == versions::STATE_RECORD
            && previous.is_none_or(|old| self.generation > old.generation || self == old)
    }

    pub(crate) fn read(path: &Path) -> Result<Self> {
        let route: Self = cell_host::read_json(path)?;
        if route.version != versions::STATE_RECORD {
            return Err(Error::internal("unsupported publisher route version"));
        }
        // Shape and membership are checked before this route can acknowledge traffic.
        Ok(route)
    }

    pub(crate) fn write(&self, path: &Path) -> Result<()> {
        if !self.valid() {
            return Err(Error::internal("invalid publisher route set"));
        }
        Ok(cell_host::atomic_json(path, self)?)
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ConnectionMetrics {
    pub version: u32,
    pub collected_at: BootTime,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Snapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpInspection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<ConnectionMetrics>,
    pub version: u32,
    pub workload: WorkloadId,
    pub host_boot_id: BootId,
    pub process: ProcessIdentity,
    pub generation: u64,
    pub bound: bool,
    pub targets: Vec<PublicationTarget>,
    pub connections: BTreeMap<AttemptId, u32>,
    pub error: Option<String>,
}

impl Snapshot {
    pub(crate) fn read(path: &Path, id: WorkloadId) -> Result<Self> {
        let snapshot: Self = cell_host::read_json(path)?;
        if snapshot.version != versions::STATE_RECORD {
            return Err(Error::internal("publisher snapshot version mismatch"));
        }

        if snapshot.workload != id {
            return Err(Error::internal("publisher snapshot identity mismatch"));
        }

        if !(Route {
            version: versions::STATE_RECORD,
            generation: snapshot.generation,
            targets: snapshot.targets.clone(),
        })
        .valid()
        {
            return Err(Error::internal("publisher snapshot target set is invalid"));
        }
        Ok(snapshot)
    }
}
