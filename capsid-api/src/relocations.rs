use axum::{
    Json, Router,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    RelocationId,
    api::route,
    relocation::{MoveRequest, Relocation},
};

use super::{ApiState, control::relocations as control};

pub(crate) async fn create(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<MoveRequest>,
) -> Result<Json<Relocation>> {
    state
        .call(control::Move { target, request })
        .await
        .map(Json)
}

pub(crate) async fn create_for_workload(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<MoveRequest>,
) -> Result<Json<Relocation>> {
    state
        .call(control::MoveService { target, request })
        .await
        .map(Json)
}

pub(crate) async fn list(state: ApiState) -> Result<Json<Vec<Relocation>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    state: ApiState,
    Path(id): Path<RelocationId>,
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
