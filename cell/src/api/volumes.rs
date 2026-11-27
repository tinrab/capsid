use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::IdempotentRequest;
use cell_model::api::route;
use cell_model::volume::{CreateRequest, Inspection, Volume};

use super::{ApiState, control::volumes as control};
use crate::{
    error::{Error, Result},
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Volume>, Error> {
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Volume>>, Error> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Inspection>, Error> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Volume>, Error> {
    state
        .call(control::Remove {
            target,
            request_id: request.request_id,
        })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::VOLUMES, get(list).post(create))
        .route(route::VOLUME, get(inspect))
        .route(route::VOLUME_REMOVE, post(remove))
}
