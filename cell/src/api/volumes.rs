use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::{
    IdempotentRequest,
    api::route,
    relocation::MoveRequest,
    volume::{CreateRequest, Inspection, Volume},
};

use super::{ApiState, control::volumes as control};
use crate::error::Result;

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Volume>> {
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Volume>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Inspection>> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Volume>> {
    state
        .call(control::Remove {
            target,
            request_id: request.request_id,
        })
        .await
        .map(Json)
}

pub(crate) async fn relocate(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<MoveRequest>,
) -> Result<Json<Volume>> {
    state
        .call(control::Move { target, request })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::VOLUMES, get(list).post(create))
        .route(route::VOLUME, get(inspect))
        .route(route::VOLUME_REMOVE, post(remove))
        .route(route::VOLUME_MOVE, post(relocate))
}
