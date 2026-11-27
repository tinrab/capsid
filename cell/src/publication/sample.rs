use std::{collections::BTreeMap, path::Path};

use cell_host::StateLayout;
use cell_model::{
    AttemptId, ProcessIdentity, WorkloadId,
    publication::{HttpInspection, PublicationTarget, SAMPLE_MAX_AGE_MS},
    time::BootTime,
};

use super::{
    state::{alive, read_snapshot},
    wire::Route,
};
use crate::{
    error::{Error, Result},
    versions,
};

pub(crate) struct ConnectionSample {
    pub http: Option<HttpInspection>,
    pub process: ProcessIdentity,
    pub route_generation: u64,
    pub targets: Vec<PublicationTarget>,
    pub connections: BTreeMap<AttemptId, u32>,
    pub collected_at: BootTime,
}

pub(crate) fn connection_sample(
    root: &Path,
    id: WorkloadId,
    minimum: &BootTime,
    now: &BootTime,
) -> Result<ConnectionSample> {
    let snapshot =
        read_snapshot(root, id)?.ok_or_else(|| Error::internal("publication sample is missing"))?;
    if !alive(&snapshot)? || !snapshot.bound || snapshot.error.is_some() {
        return Err(Error::internal(
            "publication owner is unavailable or has an error",
        ));
    }

    let metrics = snapshot
        .metrics
        .ok_or_else(|| Error::internal("publisher does not supply complete connection samples"))?;
    if metrics.version != versions::STATE_RECORD
        || !metrics.collected_at.reached_by(now)
        || !minimum.reached_by(&metrics.collected_at)
        || now.ms.saturating_sub(metrics.collected_at.ms) > SAMPLE_MAX_AGE_MS
    {
        return Err(Error::internal(
            "publication sample is stale or precedes this observer",
        ));
    }

    let route = Route::read(&root.publisher(id).route())?;
    if !route.valid()
        || route.generation != snapshot.generation
        || route.targets != snapshot.targets
    {
        return Err(Error::internal(
            "publisher has not acknowledged the current route",
        ));
    }
    Ok(ConnectionSample {
        http: snapshot.http,
        process: snapshot.process,
        route_generation: snapshot.generation,
        targets: snapshot.targets,
        connections: snapshot.connections,
        collected_at: metrics.collected_at,
    })
}
