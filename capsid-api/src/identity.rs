use axum::{
    Json,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    api::route,
    identity::{Discovery, Jwks, RotateRequest, Settings, SettingsUpdate, Status},
};

use crate::{
    ApiState,
    access::{Access, CLUSTER_WIDE, Routes},
    control::identity as control,
};

async fn inspect(state: ApiState) -> Result<Json<Status>> {
    state.reply(control::Inspect).await
}

async fn set(state: ApiState, Json(update): Json<SettingsUpdate>) -> Result<Json<Settings>> {
    state.reply(control::Set { update }).await
}

async fn rotate(state: ApiState, Json(request): Json<RotateRequest>) -> Result<Json<Status>> {
    state.reply(control::Rotate { request }).await
}

// Open routes have no caller to act as.
async fn discovery(state: ApiState) -> Result<Json<Discovery>> {
    state.controller.call(control::Discover).await.map(Json)
}

async fn jwks(state: ApiState) -> Result<Json<Jwks>> {
    state.controller.call(control::Keys).await.map(Json)
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::IDENTITY, CLUSTER_WIDE, get(inspect))
        .route(route::IDENTITY_SETTINGS, CLUSTER_WIDE, post(set))
        .route(route::IDENTITY_ROTATE, CLUSTER_WIDE, post(rotate))
        .route(route::IDENTITY_DISCOVERY, Access::Open, get(discovery))
        .route(route::IDENTITY_JWKS, Access::Open, get(jwks))
}
