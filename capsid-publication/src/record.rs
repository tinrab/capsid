use std::{collections::BTreeMap, path::Path};

use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, ProcessIdentity, WorkloadId,
    publication::{HttpInspection, PublicationTarget, Route},
    time::{BootId, BootTime},
    versions,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionMetrics {
    pub version: u32,
    pub collected_at: BootTime,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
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
    pub fn read(path: &Path, id: WorkloadId) -> Result<Self> {
        let snapshot: Self = capsid_host::read_json(path)?;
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
            split: None,
        })
        .valid()
        {
            return Err(Error::internal("publisher snapshot target set is invalid"));
        }
        Ok(snapshot)
    }
}
