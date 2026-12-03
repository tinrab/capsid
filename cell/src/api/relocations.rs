use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::{
    api::route,
    relocation::{MoveRequest, Relocation},
};
use uuid::Uuid;

use super::{ApiState, control::relocations as control};
use crate::error::Result;

pub(crate) async fn create(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<MoveRequest>,
) -> Result<Json<Relocation>> {
    state
        .call(control::Move { target, request })
        .await
        .map(Json)
}

pub(crate) async fn create_for_workload(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<MoveRequest>,
) -> Result<Json<Relocation>> {
    state
        .call(control::MoveService { target, request })
        .await
        .map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Relocation>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(id): Path<Uuid>,
) -> Result<Json<Relocation>> {
    state.call(control::Get { id }).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::INSTANCE_MOVE, post(create))
        .route(route::WORKLOAD_MOVE, post(create_for_workload))
        .route(route::RELOCATIONS, get(list))
        .route(route::RELOCATION, get(inspect))
}
