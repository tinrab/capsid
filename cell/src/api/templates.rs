//! Filesystem templates use the selected daemon's authenticated management boundary.

use super::{Action, ApiError, ApiState};
use crate::template::{CreateRequest, RemoveRequest};
use axum::{
    Json,
    extract::{Path, State},
};
use serde_json::Value;

pub(super) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::TemplateCreate(request)).await
}
pub(super) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::Templates).await
}
pub(super) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Template(target)).await
}
pub(super) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::TemplateRemove(target, request)).await
}
