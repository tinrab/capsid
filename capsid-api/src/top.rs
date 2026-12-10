use axum::{Json, routing::get};
use capsid_error::Result;
use capsid_model::{access::ObjectKind, api::route, top::Top};

use crate::{
    ApiState,
    access::{Routes, collection},
    control::top as control,
};

async fn top(state: ApiState) -> Result<Json<Top>> {
    state.reply(control::Get).await
}

pub(crate) fn routes() -> Routes {
    Routes::new().route(
        route::TOP,
        collection(ObjectKind::Instance).on_leader(),
        get(top),
    )
}
