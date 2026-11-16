use axum::{
    Json,
    extract::{Path, State},
};
use serde_json::Value;

use super::{Action, ApiError, ApiState};
use crate::job_group::{CreateRequest, MutationRequest, SubmitRequest};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, ApiError> {
    request.spec.validate()?;
    state.call(Action::GroupCreate(request)).await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::Groups).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Group(target)).await
}

pub(crate) async fn submit(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<SubmitRequest>,
) -> Result<Json<Value>, ApiError> {
    request.spec.validate()?;
    state.call(Action::GroupSubmit(target, request)).await
}

pub(crate) async fn cancel(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<MutationRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::GroupCancel(target, request)).await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<MutationRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::GroupRemove(target, request)).await
}
