use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path},
    handler::Handler as _,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    api::route,
    script::{DeployRequest, Inspection, MAX_SOURCE_BYTES, RollbackRequest, Script, Version},
};

use crate::{ApiState, control::scripts as control};

// A deploy carries every module, escaped in JSON, beside its spec.
const MAX_DEPLOY_BYTES: usize = 4 * MAX_SOURCE_BYTES;

pub(crate) async fn deploy(
    state: ApiState,
    Json(request): Json<DeployRequest>,
) -> Result<Json<Version>> {
    state.call(control::Deploy { request }).await.map(Json)
}

pub(crate) async fn list(state: ApiState) -> Result<Json<Vec<Script>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Inspection>> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn rollback(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RollbackRequest>,
) -> Result<Json<Script>> {
    state
        .call(control::Rollback { target, request })
        .await
        .map(Json)
}

pub(crate) async fn remove(state: ApiState, Path(target): Path<String>) -> Result<Json<Script>> {
    state.call(control::Remove { target }).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(
            route::SCRIPTS,
            get(list).post(deploy.layer(DefaultBodyLimit::max(MAX_DEPLOY_BYTES))),
        )
        .route(route::SCRIPT, get(inspect))
        .route(route::SCRIPT_ROLLBACK, post(rollback))
        .route(route::SCRIPT_REMOVE, post(remove))
}
