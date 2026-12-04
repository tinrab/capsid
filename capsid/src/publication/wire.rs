use std::{collections::BTreeMap, path::Path};

use capsid_model::{
    AttemptId, ProcessIdentity, WorkloadId,
    publication::{HttpInspection, PublicationTarget, Route},
    time::{BootId, BootTime},
    versions,
};
use serde::{Deserialize, Serialize};

use capsid_error::{Error, Result};

pub(crate) fn load_route(path: &Path) -> Result<Route> {
    let route: Route = capsid_host::read_json(path)?;
    if route.version != versions::STATE_RECORD {
        return Err(Error::internal("unsupported publisher route version"));
    }
    // Shape and membership are checked before this route can acknowledge traffic.
    Ok(route)
}

pub(crate) fn save_route(path: &Path, route: &Route) -> Result<()> {
    if !route.valid() {
        return Err(Error::internal("invalid publisher route set"));
    }
    Ok(capsid_host::atomic_json(path, route)?)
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
        })
        .valid()
        {
            return Err(Error::internal("publisher snapshot target set is invalid"));
        }
        Ok(snapshot)
    }
}
