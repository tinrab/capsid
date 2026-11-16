use axum::{
    Json,
    extract::{Path, State},
};
use serde_json::Value;

use super::{Action, ApiState, Error, NetworkAction};
use crate::{
    domain::IdempotentRequest,
    error::Result,
    private_network::{ConnectRequest, CreateRequest},
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, Error> {
    request.spec.validate()?;
    state
        .call(Action::Network(NetworkAction::Create { request }))
        .await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Network(NetworkAction::List)).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Network(NetworkAction::Get { target }))
        .await
}

pub(crate) async fn status(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Network(NetworkAction::Status { target }))
        .await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Network(NetworkAction::Remove {
            target,
            request_id: request.request_id,
        }))
        .await
}

pub(crate) async fn connect(
    State(state): State<ApiState>,
    Json(request): Json<ConnectRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Network(NetworkAction::Connect { request }))
        .await
}
