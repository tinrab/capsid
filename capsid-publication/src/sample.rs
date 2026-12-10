use std::collections::BTreeMap;

use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, ProcessIdentity, WorkloadId, publication::SAMPLE_MAX_AGE_MS, time::UnixMillis,
};

use crate::state::{alive, read_snapshot};

pub struct ConnectionSample {
    pub process: ProcessIdentity,
    pub route_generation: u64,
    pub admission: u64,
    pub waiting: u32,
    pub connections: BTreeMap<AttemptId, u32>,
    pub collected_at: UnixMillis,
}

// What the publisher on this host last counted, unless it is gone, cannot
// serve, or has not counted for a while.
pub fn connection_sample(
    root: &StateRoot,
    id: WorkloadId,
    now: UnixMillis,
) -> Result<Option<ConnectionSample>> {
    let Some(snapshot) = read_snapshot(root, id)? else {
        return Ok(None);
    };
    if !snapshot.bound || snapshot.error.is_some() || !alive(&snapshot)? {
        return Ok(None);
    }

    Ok(snapshot
        .metrics
        .map(|metrics| metrics.collected_at)
        .filter(|at| at.reached_by(now) && now < at.after(SAMPLE_MAX_AGE_MS))
        .map(|collected_at| ConnectionSample {
            process: snapshot.process,
            route_generation: snapshot.generation,
            admission: snapshot.admission,
            waiting: snapshot.waiting,
            connections: snapshot.connections,
            collected_at,
        }))
}
