use axum::{
    Json,
    extract::{Path, Query},
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest,
    access::ObjectKind,
    api::{Creation, route},
    checkpoint::{Checkpoint, CreateRequest, ForkRequest, RestoreReply, ShareRequest},
};

use crate::{
    ApiState,
    access::{Routes, collection, forkable_checkpoint, record},
    control::checkpoints as control,
    pages::{Listed, PageQuery},
};

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Checkpoint>> {
    state.reply(control::Create { request }).await
}

async fn list(state: ApiState, Query(query): Query<PageQuery>) -> Result<Listed<Checkpoint>> {
    let after = query.after;
    state.call(control::List { after }).await.map(Listed)
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Checkpoint>> {
    state.reply(control::Get { target }).await
}

async fn restore(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<RestoreReply>> {
    state.reply(control::Restore { target, request }).await
}

async fn fork(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ForkRequest>,
) -> Result<Json<Vec<Creation>>> {
    state.reply(control::Fork { target, request }).await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Checkpoint>> {
    state.reply(control::Remove { target, request }).await
}

async fn export(state: ApiState, Path(target): Path<String>) -> Result<Json<Checkpoint>> {
    state.reply(control::Export { target }).await
}

async fn share(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ShareRequest>,
) -> Result<Json<Checkpoint>> {
    state
        .reply(control::Share {
            target,
            shared: request.shared,
        })
        .await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::CHECKPOINTS,
            collection(ObjectKind::Checkpoint),
            get(list).post(create),
        )
        .route(
            route::CHECKPOINT,
            record(ObjectKind::Checkpoint),
            get(inspect),
        )
        .route(
            route::CHECKPOINT_RESTORE,
            record(ObjectKind::Checkpoint),
            post(restore),
        )
        .route(route::CHECKPOINT_FORK, forkable_checkpoint(), post(fork))
        .route(
            route::CHECKPOINT_REMOVE,
            record(ObjectKind::Checkpoint),
            post(remove),
        )
        .route(
            route::CHECKPOINT_EXPORT,
            record(ObjectKind::Checkpoint),
            post(export),
        )
        .route(
            route::CHECKPOINT_SHARE,
            record(ObjectKind::Checkpoint),
            post(share),
        )
}
