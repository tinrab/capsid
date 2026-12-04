use axum::{
    Json, Router,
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

use super::ApiState;

pub(crate) async fn cache_usage(state: ApiState) -> Result<Json<CacheUsage>> {
    let (cache, root) = (state.cache, state.root);
    let usage = tokio::task::spawn_blocking(move || {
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

pub(crate) async fn release_transfer(
    state: ApiState,
    Path(id): Path<TransferId>,
) -> Result<Json<Released>> {
    tokio::task::spawn_blocking(move || state.cache.lock()?.consume(id)).await??;
    Ok(Json(Released { released: id }))
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::CACHE, get(cache_usage))
        .route(route::TRANSFER_RELEASE, post(release_transfer))
}
