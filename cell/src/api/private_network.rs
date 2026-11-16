use axum::{
    Json,
    extract::{Path, State},
};
use serde_json::Value;

use super::{Action, ApiError, ApiState};
use crate::private_network::{ConnectRequest, CreateRequest, RemoveRequest};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, ApiError> {
    request.spec.validate()?;
    state.call(Action::NetworkCreate(request)).await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::Networks).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Network(target)).await
}

pub(crate) async fn status(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::NetworkStatus(target)).await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Value>, ApiError> {
    state
        .call(Action::NetworkRemove(target, request.request_id))
        .await
}

pub(crate) async fn connect(
    State(state): State<ApiState>,
    Json(request): Json<ConnectRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::PrivateConnect(request)).await
}
