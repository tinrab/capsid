use axum::{
    Json, Router,
    extract::Path,
    routing::{get, post},
};
use capsid_model::{
    IdempotentRequest,
    api::{ShareRequest, route},
    template::{CreateRequest, Inspection},
};

use super::{ApiState, control::templates as control};
use crate::error::Result;

pub(crate) async fn create(
    state: ApiState,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Inspection>> {
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(state: ApiState) -> Result<Json<Vec<Inspection>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Inspection>> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Inspection>> {
    state
        .call(control::Remove { target, request })
        .await
        .map(Json)
}

pub(crate) async fn share(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ShareRequest>,
) -> Result<Json<Inspection>> {
    state
        .call(control::Share {
            target,
            shared: request.shared,
        })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::TEMPLATES, get(list).post(create))
        .route(route::TEMPLATE, get(inspect))
        .route(route::TEMPLATE_REMOVE, post(remove))
        .route(route::TEMPLATE_SHARE, post(share))
}
