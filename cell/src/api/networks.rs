use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::IdempotentRequest;

use super::{ApiState, Error, control::networks as control};
use crate::{
    client::route,
    error::Result,
    private_network::{ConnectRequest, CreateRequest, Inspection, Network, Route},
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Network>, Error> {
    request.spec.validate()?;
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Network>>, Error> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Network>, Error> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn status(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Inspection>, Error> {
    state.call(control::Status { target }).await.map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Network>, Error> {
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
) -> Result<Json<Route>, Error> {
    state.call(control::Connect { request }).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/private/connect", post(connect))
        .route(route::NETWORKS, get(list).post(create))
        .route("/v1/networks/{target}", get(inspect))
        .route("/v1/networks/{target}/status", get(status))
        .route("/v1/networks/{target}/remove", post(remove))
}
