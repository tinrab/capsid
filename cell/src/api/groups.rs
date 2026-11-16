use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use serde_json::Value;

use super::{Action, ApiState, Error, GroupAction};
use crate::{
    domain::IdempotentRequest,
    error::Result,
    job::group::{CreateRequest, SubmitRequest},
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, Error> {
    request.spec.validate()?;
    state
        .call(Action::Group(GroupAction::Create { request }))
        .await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Group(GroupAction::List)).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state.call(Action::Group(GroupAction::Get { target })).await
}

pub(crate) async fn submit(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<SubmitRequest>,
) -> Result<Json<Value>, Error> {
    request.spec.validate()?;
    state
        .call(Action::Group(GroupAction::Submit { target, request }))
        .await
}

pub(crate) async fn cancel(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Group(GroupAction::Cancel { target, request }))
        .await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Group(GroupAction::Remove { target, request }))
        .await
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/job-groups", get(list).post(create))
        .route("/v1/job-groups/{target}", get(inspect))
        .route("/v1/job-groups/{target}/submit", post(submit))
        .route("/v1/job-groups/{target}/cancel", post(cancel))
        .route("/v1/job-groups/{target}/remove", post(remove))
}
