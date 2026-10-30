//! Private network resource boundary; application gateways share the control owner.
use super::{Action, ApiError, ApiState};
use crate::private_network::{ConnectRequest, CreateRequest, RemoveRequest};
use axum::{
    Json,
    extract::{Path, State},
};
use serde_json::Value;

pub(super) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, ApiError> {
    request.spec.validate()?;
    state.call(Action::NetworkCreate(request)).await
}
pub(super) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::Networks).await
}
pub(super) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Network(target)).await
}
pub(super) async fn status(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::NetworkStatus(target)).await
}
pub(super) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Value>, ApiError> {
    state
        .call(Action::NetworkRemove(target, request.request_id))
        .await
}

pub(super) async fn connect(
    State(state): State<ApiState>,
    Json(request): Json<ConnectRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::PrivateConnect(request)).await
}
