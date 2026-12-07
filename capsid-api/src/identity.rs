use axum::{
    Json, Router,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    api::route,
    identity::{Discovery, Jwks, RotateRequest, Settings, SettingsUpdate, Status},
};

use crate::{ApiState, control::identity as control};

async fn inspect(state: ApiState) -> Result<Json<Status>> {
    state.call(control::Inspect).await.map(Json)
}

async fn set(state: ApiState, Json(update): Json<SettingsUpdate>) -> Result<Json<Settings>> {
    state.call(control::Set { update }).await.map(Json)
}

async fn rotate(state: ApiState, Json(request): Json<RotateRequest>) -> Result<Json<Status>> {
    state.call(control::Rotate { request }).await.map(Json)
}

// Open routes have no caller to act as.
async fn discovery(state: ApiState) -> Result<Json<Discovery>> {
    state.controller.call(control::Discover).await.map(Json)
}

async fn jwks(state: ApiState) -> Result<Json<Jwks>> {
    state.controller.call(control::Keys).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::IDENTITY, get(inspect))
        .route(route::IDENTITY_SETTINGS, post(set))
        .route(route::IDENTITY_ROTATE, post(rotate))
        .route(route::IDENTITY_DISCOVERY, get(discovery))
        .route(route::IDENTITY_JWKS, get(jwks))
}
