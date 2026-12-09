use axum::{Json, routing::get};
use capsid_model::{
    api::{Health, VERSION, route},
    execution::HISTORY_CAPACITY,
    publication::MAX_ROUTED_ATTEMPTS,
};
use capsid_protocol::forwarding;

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
        max_published_ports: forwarding::MAX_PORTS,
        max_routed_targets: MAX_ROUTED_ATTEMPTS,
        historical_attempt_capacity: HISTORY_CAPACITY,
    })
}

pub(crate) fn routes() -> Routes {
    Routes::new().route(route::HEALTH, Access::Open, get(health))
}
