use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use serde::Serialize;
use serde_json::Value;

use super::{ApiState, Error};
use crate::{domain::TransferId, error::Result};

pub(crate) async fn cache_usage(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    let cache = state.cache;
    let usage = tokio::task::spawn_blocking(move || cache.lock()?.usage()).await??;
    Ok(Json(serde_json::to_value(usage)?))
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
        .route("/v1/cache", get(cache_usage))
        .route("/v1/transfers/{id}/release", post(release_transfer))
}
