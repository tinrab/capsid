use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    RelocationId,
    access::ObjectKind,
    api::route,
    relocation::{MoveRequest, Relocation},
};

use crate::{
    ApiState,
    access::{CLUSTER_WIDE, Routes, record},
    control::relocations as control,
};

async fn create(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<MoveRequest>,
) -> Result<Json<Relocation>> {
    state.reply(control::Move { target, request }).await
}

async fn create_for_workload(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<MoveRequest>,
) -> Result<Json<Relocation>> {
    state.reply(control::MoveService { target, request }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Relocation>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(id): Path<RelocationId>) -> Result<Json<Relocation>> {
    state.reply(control::Get { id }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::INSTANCE_MOVE,
            record(ObjectKind::Instance),
            post(create),
        )
        .route(
            route::WORKLOAD_MOVE,
            record(ObjectKind::Workload),
            post(create_for_workload),
        )
        .route(route::RELOCATIONS, CLUSTER_WIDE, get(list))
        .route(route::RELOCATION, CLUSTER_WIDE, get(inspect))
}
