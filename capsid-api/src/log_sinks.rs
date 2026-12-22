use axum::{Json, routing::get};
use capsid_error::Result;
use capsid_model::{
    access::ObjectKind,
    api::route,
    logs::{SetSinkRequest, SinkStatus},
};

use crate::{
    ApiState,
    access::{Routes, collection},
    control::log_sinks as control,
};

async fn inspect(state: ApiState) -> Result<Json<SinkStatus>> {
    state.reply(control::Get).await
}

async fn set(state: ApiState, Json(request): Json<SetSinkRequest>) -> Result<Json<SinkStatus>> {
    state.reply(control::Set { sink: request.sink }).await
}

// A sink sends a project's output elsewhere, with its secrets, as an egress
// policy lets its instances do.
pub(crate) fn routes() -> Routes {
    Routes::new().route(
        route::LOG_SINK,
        collection(ObjectKind::Egress),
        get(inspect).post(set),
    )
}
