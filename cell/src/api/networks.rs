use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::{
    IdempotentRequest, Valid,
    api::route,
    private_network::{CreateRequest, Inspection, Network},
};

use super::{ApiState, control::networks as control};
use crate::{
    error::Result,
    private_network::{ConnectRequest, Route},
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Network>> {
    state
        .call(control::Create {
            request_id: request.request_id,
            spec: Valid::create(request.spec)?,
        })
        .await
        .map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Network>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Network>> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn status(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Inspection>> {
    state.call(control::Status { target }).await.map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Network>> {
    state
        .call(control::Remove {
            target,
            request_id: request.request_id,
        })
        .await
        .map(Json)
}

pub(crate) async fn connect(
    State(state): State<ApiState>,
    Json(request): Json<ConnectRequest>,
) -> Result<Json<Route>> {
    state.call(control::Connect { request }).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::PRIVATE_CONNECT, post(connect))
        .route(route::NETWORKS, get(list).post(create))
        .route(route::NETWORK, get(inspect))
        .route(route::NETWORK_STATUS, get(status))
        .route(route::NETWORK_REMOVE, post(remove))
}
