use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    api::route,
    keyring::{Added, SealKind, SealRequest, Status, UnsealRequest},
};

use crate::{
    ApiState,
    access::{CLUSTER_WIDE, Routes},
    control::keyring as control,
};

async fn inspect(state: ApiState) -> Result<Json<Status>> {
    state.reply(control::Inspect).await
}

async fn initialize(state: ApiState, Json(seal): Json<SealRequest>) -> Result<Json<Added>> {
    state.reply(control::Initialize { seal }).await
}

async fn add_seal(state: ApiState, Json(seal): Json<SealRequest>) -> Result<Json<Added>> {
    state.reply(control::AddSeal { seal }).await
}

async fn remove_seal(state: ApiState, Path(kind): Path<String>) -> Result<Json<Status>> {
    let kind: SealKind = kind.parse()?;
    state.reply(control::RemoveSeal { kind }).await
}

async fn unseal(state: ApiState, Json(request): Json<UnsealRequest>) -> Result<Json<Status>> {
    state
        .reply(control::Unseal {
            share: request.share,
        })
        .await
}

async fn rotate(state: ApiState) -> Result<Json<Status>> {
    state.reply(control::Rotate).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::KEYRING, CLUSTER_WIDE, get(inspect))
        .route(route::KEYRING_INIT, CLUSTER_WIDE, post(initialize))
        .route(route::KEYRING_SEALS, CLUSTER_WIDE, post(add_seal))
        .route(route::KEYRING_SEAL_REMOVE, CLUSTER_WIDE, post(remove_seal))
        .route(route::KEYRING_UNSEAL, CLUSTER_WIDE, post(unseal))
        .route(route::KEYRING_ROTATE, CLUSTER_WIDE, post(rotate))
}
