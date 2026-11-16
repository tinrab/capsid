use axum::{
    Json,
    extract::{Path, State},
};
use serde_json::Value;

use super::{Action, ApiState, Error};
use crate::{checkpoint::CreateRequest, domain::IdempotentRequest, error::Result};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, Error> {
    state.call(Action::CheckpointCreate(request)).await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Checkpoints).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state.call(Action::Checkpoint(target)).await
}

pub(crate) async fn restore(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    state.call(Action::CheckpointRestore(target, request)).await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    state.call(Action::CheckpointRemove(target, request)).await
}
