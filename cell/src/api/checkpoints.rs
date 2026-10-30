//! Checkpoint resources stay on the selected standalone daemon.

use super::{Action, ApiError, ApiState};
use crate::checkpoint::{CreateRequest, MutationRequest};
use axum::{
    Json,
    extract::{Path, State},
};
use serde_json::Value;

pub(super) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::CheckpointCreate(request)).await
}
pub(super) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::Checkpoints).await
}
pub(super) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Checkpoint(target)).await
}
pub(super) async fn restore(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<MutationRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::CheckpointRestore(target, request)).await
}
pub(super) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<MutationRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::CheckpointRemove(target, request)).await
}
