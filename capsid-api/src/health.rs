use axum::{Json, routing::get};
use capsid_model::api::{Health, Limits, VERSION, route};

use crate::{
    ApiState,
    access::{Access, Routes},
};

async fn health(state: ApiState) -> Json<Health> {
    Json(Health {
        api_version: VERSION,
        mode: state.mode,
        keyring_sealed: state.keyring.is_sealed(),
        remote_attachment_channels: Some(state.cluster.attachments.usage()),
        limits: Limits::CURRENT,
    })
}

pub(crate) fn routes() -> Routes {
    Routes::new().route(route::HEALTH, Access::Open, get(health))
}
