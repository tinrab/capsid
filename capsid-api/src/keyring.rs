use axum::{
    Json, Router,
    extract::Path,
    routing::{get, post},
};
use capsid_error::{Error, Result};
use capsid_model::{
    api::route,
    keyring::{Added, SealKind, SealRequest, Status, UnsealRequest},
};

use crate::{ApiState, control::keyring as control};

async fn inspect(state: ApiState) -> Result<Json<Status>> {
    state.call(control::Inspect).await.map(Json)
}

async fn initialize(state: ApiState, Json(seal): Json<SealRequest>) -> Result<Json<Added>> {
    state.call(control::Initialize { seal }).await.map(Json)
}

async fn add_seal(state: ApiState, Json(seal): Json<SealRequest>) -> Result<Json<Added>> {
    state.call(control::AddSeal { seal }).await.map(Json)
}

async fn remove_seal(state: ApiState, Path(kind): Path<String>) -> Result<Json<Status>> {
    let kind = SealKind::from_name(&kind).ok_or_else(|| Error::invalid("unknown seal kind"))?;
    state.call(control::RemoveSeal { kind }).await.map(Json)
}

async fn unseal(state: ApiState, Json(request): Json<UnsealRequest>) -> Result<Json<Status>> {
    state
        .call(control::Unseal {
            share: request.share,
        })
        .await
        .map(Json)
}

async fn rotate(state: ApiState) -> Result<Json<Status>> {
    state.call(control::Rotate).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::KEYRING, get(inspect))
        .route(route::KEYRING_INIT, post(initialize))
        .route(route::KEYRING_SEALS, post(add_seal))
        .route(route::KEYRING_SEAL_REMOVE, post(remove_seal))
        .route(route::KEYRING_UNSEAL, post(unseal))
        .route(route::KEYRING_ROTATE, post(rotate))
}
