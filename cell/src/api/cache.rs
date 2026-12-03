use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::{
    TransferId,
    api::{CacheUsage, route},
};
use serde::Serialize;

use super::ApiState;
use crate::{
    error::{Error, Result},
    supervisor::snapshot,
};

pub(crate) async fn cache_usage(State(state): State<ApiState>) -> Result<Json<CacheUsage>> {
    let (cache, root) = (state.cache, state.root);
    let usage = tokio::task::spawn_blocking(move || {
        let mut usage = cache.lock()?.usage()?;
        (usage.snapshots, usage.snapshot_bytes) = snapshot::usage(&root)?;
        Ok::<_, Error>(usage)
    })
    .await??;
    Ok(Json(usage))
}

#[derive(Serialize)]
pub(crate) struct Released {
    released: TransferId,
}

pub(crate) async fn release_transfer(
    State(state): State<ApiState>,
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
