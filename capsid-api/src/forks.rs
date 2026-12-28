use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    RequestId,
    access::ObjectKind,
    api::route,
    fork::{Fork, ForkRequest},
};

use crate::{
    ApiState,
    access::{Routes, collection, forkable_checkpoint, record},
    control::forks as control,
};

async fn fork_instance(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ForkRequest>,
) -> Result<Json<Fork>> {
    state.reply(control::Instance { target, request }).await
}

async fn fork_checkpoint(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ForkRequest>,
) -> Result<Json<Fork>> {
    state.reply(control::Checkpoint { target, request }).await
}

async fn inspect(state: ApiState, Path(id): Path<RequestId>) -> Result<Json<Fork>> {
    state.reply(control::Get { id }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::INSTANCE_FORK,
            record(ObjectKind::Instance),
            post(fork_instance),
        )
        .route(
            route::CHECKPOINT_FORK,
            forkable_checkpoint(),
            post(fork_checkpoint),
        )
        .route(route::FORK, collection(ObjectKind::Instance), get(inspect))
}
