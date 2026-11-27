use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::IdempotentRequest;
use cell_model::api::route;

use super::{ApiState, Error, control::groups as control};
use crate::{
    error::Result,
    job::group::{CreateRequest, Group, Inspection, SubmitRequest},
    workload,
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Inspection>, Error> {
    request.spec.validate()?;
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Group>>, Error> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Inspection>, Error> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn submit(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<SubmitRequest>,
) -> Result<Json<workload::Inspection>, Error> {
    request.spec.validate()?;
    state
        .call(control::Submit { target, request })
        .await
        .map(Json)
}

pub(crate) async fn cancel(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Inspection>, Error> {
    state
        .call(control::Cancel { target, request })
        .await
        .map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Inspection>, Error> {
    state
        .call(control::Remove { target, request })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::JOB_GROUPS, get(list).post(create))
        .route(route::JOB_GROUP, get(inspect))
        .route(route::JOB_GROUP_SUBMIT, post(submit))
        .route(route::JOB_GROUP_CANCEL, post(cancel))
        .route(route::JOB_GROUP_REMOVE, post(remove))
}
