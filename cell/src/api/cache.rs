use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::TransferId;
use serde::Serialize;
use cell_model::api::route;

use super::{ApiState, Error};
use crate::{error::Result, storage::CacheUsage};

pub(crate) async fn cache_usage(State(state): State<ApiState>) -> Result<Json<CacheUsage>, Error> {
    let cache = state.cache;
    let usage = tokio::task::spawn_blocking(move || cache.lock()?.usage()).await??;
    Ok(Json(usage))
}

#[derive(Serialize)]
pub(crate) struct Released {
    released: TransferId,
}

pub(crate) async fn release_transfer(
    State(state): State<ApiState>,
    Path(id): Path<TransferId>,
) -> Result<Json<Released>, Error> {
    tokio::task::spawn_blocking(move || state.cache.lock()?.consume(id)).await??;
    Ok(Json(Released { released: id }))
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::CACHE, get(cache_usage))
        .route(route::TRANSFER_RELEASE, post(release_transfer))
}
