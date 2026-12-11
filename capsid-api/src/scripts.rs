use axum::{
    Json,
    extract::{DefaultBodyLimit, Path},
    handler::Handler as _,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    access::ObjectKind,
    api::route,
    script::{
        DeployRequest, HostSettings, HostStatus, Inspection, MAX_SOURCE_BYTES, RollbackRequest,
        Script, Version,
    },
};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::scripts as control,
};

// A deploy carries every module, escaped in JSON, beside its spec.
const MAX_DEPLOY_BYTES: usize = 4 * MAX_SOURCE_BYTES;

async fn deploy(state: ApiState, Json(request): Json<DeployRequest>) -> Result<Json<Version>> {
    state.reply(control::Deploy { request }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Script>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Get { target }).await
}

async fn rollback(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RollbackRequest>,
) -> Result<Json<Script>> {
    state.reply(control::Rollback { target, request }).await
}

async fn remove(state: ApiState, Path(target): Path<String>) -> Result<Json<Script>> {
    state.reply(control::Remove { target }).await
}

async fn host(state: ApiState) -> Result<Json<HostStatus>> {
    state.reply(control::Host).await
}

async fn set_host(state: ApiState, Json(settings): Json<HostSettings>) -> Result<Json<HostStatus>> {
    state.reply(control::SetHost { settings }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::SCRIPTS,
            collection(ObjectKind::Script),
            get(list).post(deploy.layer(DefaultBodyLimit::max(MAX_DEPLOY_BYTES))),
        )
        .route(
            route::SCRIPT_HOST,
            collection(ObjectKind::Script),
            get(host).put(set_host),
        )
        .route(route::SCRIPT, record(ObjectKind::Script), get(inspect))
        .route(
            route::SCRIPT_ROLLBACK,
            record(ObjectKind::Script),
            post(rollback),
        )
        .route(
            route::SCRIPT_REMOVE,
            record(ObjectKind::Script),
            post(remove),
        )
}
