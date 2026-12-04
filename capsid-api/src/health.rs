use axum::{Json, Router, routing::get};
use capsid_model::{
    api::{Health, VERSION, route},
    execution::HISTORY_CAPACITY,
    publication::MAX_ROUTED_ATTEMPTS,
};

use crate::ApiState;

async fn health(state: ApiState) -> Json<Health> {
    Json(Health {
        api_version: VERSION,
        mode: state.mode,
        managed_secret_key_configured: state.secret_key_configured,
        remote_attachment_channels: Some(state.cluster.attachments.usage()),
        max_published_ports: capsid_protocol::forwarding::MAX_PORTS,
        max_routed_targets: MAX_ROUTED_ATTEMPTS,
        historical_attempt_capacity: HISTORY_CAPACITY,
    })
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new().route(route::HEALTH, get(health))
}
