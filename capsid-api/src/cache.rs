use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::{Error, Result};
use capsid_model::{
    TransferId,
    api::{CacheUsage, route},
};
use capsid_supervisor::snapshot;
use serde::Serialize;
use tokio::task;

use crate::{
    ApiState,
    access::{Access, CLUSTER_WIDE, Routes},
};

async fn cache_usage(state: ApiState) -> Result<Json<CacheUsage>> {
    let (cache, root) = (state.cache, state.root);
    let usage = task::spawn_blocking(move || {
        let usage = cache.lock()?.usage()?;
        let (snapshots, snapshot_bytes) = snapshot::usage(&root)?;
        Ok::<_, Error>(CacheUsage {
            limit_bytes: usage.limit_bytes,
            used_bytes: usage.used_bytes,
            reserved_bytes: usage.reserved_bytes,
            leases: usage.leases,
            objects: usage.objects,
            reserved_objects: usage.reserved_objects,
            snapshots,
            snapshot_bytes,
        })
    })
    .await??;
    Ok(Json(usage))
}

#[derive(Serialize)]
pub(crate) struct Released {
    released: TransferId,
}

async fn release_transfer(state: ApiState, Path(id): Path<TransferId>) -> Result<Json<Released>> {
    task::spawn_blocking(move || state.cache.lock()?.consume(id)).await??;
    Ok(Json(Released { released: id }))
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::CACHE, CLUSTER_WIDE, get(cache_usage))
        .route(
            route::TRANSFER_RELEASE,
            Access::Internal,
            post(release_transfer),
        )
}
