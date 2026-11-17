use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::IdempotentRequest;

use super::{ApiState, Error, control::checkpoints as control};
use crate::{
    checkpoint::{Checkpoint, CreateRequest, RestoreReply},
    client::route,
    error::Result,
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Checkpoint>, Error> {
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Checkpoint>>, Error> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Checkpoint>, Error> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn restore(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<RestoreReply>, Error> {
    state
        .call(control::Restore { target, request })
        .await
        .map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Checkpoint>, Error> {
    state
        .call(control::Remove { target, request })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::CHECKPOINTS, get(list).post(create))
        .route("/v1/checkpoints/{target}", get(inspect))
        .route("/v1/checkpoints/{target}/restore", post(restore))
        .route("/v1/checkpoints/{target}/remove", post(remove))
}
