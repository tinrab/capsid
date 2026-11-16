use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use serde_json::Value;

use super::{Action, ApiState, CheckpointAction, Error};
use crate::{checkpoint::CreateRequest, domain::IdempotentRequest, error::Result};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Checkpoint(CheckpointAction::Create { request }))
        .await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Checkpoint(CheckpointAction::List)).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Checkpoint(CheckpointAction::Get { target }))
        .await
}

pub(crate) async fn restore(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Checkpoint(CheckpointAction::Restore {
            target,
            request,
        }))
        .await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Checkpoint(CheckpointAction::Remove {
            target,
            request,
        }))
        .await
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/checkpoints", get(list).post(create))
        .route("/v1/checkpoints/{target}", get(inspect))
        .route("/v1/checkpoints/{target}/restore", post(restore))
        .route("/v1/checkpoints/{target}/remove", post(remove))
}
