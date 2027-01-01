use axum::{Json, routing::get};
use capsid_artifact::{ImageCache, Usage};
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_model::api::{CacheUsage, WorkerCache, route};
use capsid_supervisor::snapshot;
use tokio::task;

use crate::{
    ApiState,
    access::{CLUSTER_WIDE, Routes},
};

async fn usage(state: ApiState) -> Result<Json<CacheUsage>> {
    task::spawn_blocking(move || measure(&state.root).map(Json)).await?
}

fn measure(root: &StateRoot) -> Result<CacheUsage> {
    let worker = root
        .image_options()
        .try_exists()?
        .then(|| measure_worker(root));
    Ok(CacheUsage {
        blob_bytes: capsid_host::allocated_in(&root.image_blobs())?,
        worker: worker.transpose()?,
    })
}

fn measure_worker(root: &StateRoot) -> Result<WorkerCache> {
    let Usage {
        limit_bytes,
        used_bytes,
        images,
    } = ImageCache::open(root).usage()?;
    let (snapshots, snapshot_bytes) = snapshot::usage(root)?;
    Ok(WorkerCache {
        limit_bytes,
        used_bytes,
        images,
        snapshots,
        snapshot_bytes,
    })
}

pub(crate) fn routes() -> Routes {
    Routes::new().route(route::CACHE, CLUSTER_WIDE, get(usage))
}
