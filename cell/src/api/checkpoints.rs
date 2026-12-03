use axum::{
    Json, Router,
    extract::{Path},
    routing::{get, post},
};
use cell_model::{
    IdempotentRequest,
    api::{Creation, route},
    checkpoint::{Checkpoint, CreateRequest, ForkRequest, RestoreReply},
};

use super::{ApiState, control::checkpoints as control};
use crate::error::Result;

pub(crate) async fn create(
    state: ApiState,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Checkpoint>> {
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(state: ApiState) -> Result<Json<Vec<Checkpoint>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Checkpoint>> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn restore(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<RestoreReply>> {
    state
        .call(control::Restore { target, request })
        .await
        .map(Json)
}

pub(crate) async fn fork(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ForkRequest>,
) -> Result<Json<Creation>> {
    state
        .call(control::Fork { target, request })
        .await
        .map(Json)
}

pub(crate) async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Checkpoint>> {
    state
        .call(control::Remove { target, request })
        .await
        .map(Json)
}

pub(crate) async fn export(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Checkpoint>> {
    state.call(control::Export { target }).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::CHECKPOINTS, get(list).post(create))
        .route(route::CHECKPOINT, get(inspect))
        .route(route::CHECKPOINT_RESTORE, post(restore))
        .route(route::CHECKPOINT_FORK, post(fork))
        .route(route::CHECKPOINT_REMOVE, post(remove))
        .route(route::CHECKPOINT_EXPORT, post(export))
}
