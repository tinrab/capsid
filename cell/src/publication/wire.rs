//! Publisher route and snapshot files shared by the controller and publisher process.

use crate::versions;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::Path,
};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{AttemptId, ProcessIdentity, WorkloadId},
    host,
    workload::PublicationTarget,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Route {
    pub version: u32,
    pub generation: u64,
    pub targets: Vec<PublicationTarget>,
}

impl Route {
    pub fn valid(&self) -> bool {
        if self.version != versions::STATE
            || self.targets.len() > crate::network::MAX_ROUTED_ATTEMPTS
        {
            return false;
        }
        let mut attempts = BTreeSet::new();
        let mut instances = BTreeSet::new();
        self.targets
            .iter()
            .all(|target| attempts.insert(target.attempt) && instances.insert(target.instance))
    }

    pub fn follows(&self, previous: Option<&Self>) -> bool {
        self.version == versions::STATE
            && previous.is_none_or(|old| self.generation > old.generation || self == old)
    }

    pub fn read(path: &Path) -> io::Result<Self> {
        let route: Self = host::read_json(path)?;
        if route.version != versions::STATE {
            return Err(io::Error::other("unsupported publisher route version"));
        }
        // Shape and membership are checked before this route can acknowledge traffic.
        Ok(route)
    }

    pub fn write(&self, path: &Path) -> io::Result<()> {
        if !self.valid() {
            return Err(io::Error::other("invalid publisher route set"));
        }
        host::atomic_json(path, self)
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ConnectionMetrics {
    pub version: u32,
    pub collected_at: crate::restart::BootTime,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Snapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<crate::workload::HttpInspection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<ConnectionMetrics>,
    pub version: u32,
    pub workload: WorkloadId,
    pub host_boot_id: String,
    pub process: ProcessIdentity,
    pub generation: u64,
    pub bound: bool,
    pub targets: Vec<PublicationTarget>,
    pub connections: BTreeMap<AttemptId, u32>,
    pub error: Option<String>,
}

impl Snapshot {
    pub fn read(path: &Path, id: WorkloadId) -> io::Result<Self> {
        let snapshot: Self = host::read_json(path)?;
        if snapshot.version != versions::STATE {
            return Err(io::Error::other("publisher snapshot version mismatch"));
        }
        if snapshot.workload != id {
            return Err(io::Error::other("publisher snapshot identity mismatch"));
        }
        if !(Route {
            version: versions::STATE,
            generation: snapshot.generation,
            targets: snapshot.targets.clone(),
        })
        .valid()
        {
            return Err(io::Error::other("publisher snapshot target set is invalid"));
        }
        Ok(snapshot)
    }
}
