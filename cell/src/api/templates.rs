use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::IdempotentRequest;
use cell_model::api::route;

use super::{ApiState, Error, control::templates as control};
use crate::{
    error::Result,
    template::{CreateRequest, Inspection},
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Inspection>, Error> {
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Inspection>>, Error> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Inspection>, Error> {
    state.call(control::Get { target }).await.map(Json)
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
        .route(route::TEMPLATES, get(list).post(create))
        .route(route::TEMPLATE, get(inspect))
        .route(route::TEMPLATE_REMOVE, post(remove))
}
