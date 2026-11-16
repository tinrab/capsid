use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use serde_json::Value;

use super::{Action, ApiState, VolumeAction};
use crate::error::{Error, Result};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<crate::volume::CreateRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Volume(VolumeAction::Create { request }))
        .await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Volume(VolumeAction::List)).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Volume(VolumeAction::Get { target }))
        .await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::domain::IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Volume(VolumeAction::Remove {
            target,
            request_id: request.request_id,
        }))
        .await
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/volumes", get(list).post(create))
        .route("/v1/volumes/{target}", get(inspect))
        .route("/v1/volumes/{target}/remove", post(remove))
}
