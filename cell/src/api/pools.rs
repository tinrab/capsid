use axum::{
    Json, Router,
    extract::{Path},
    routing::{get, post},
};
use cell_model::{
    api::{ClaimRelease, route},
    pool::{ChangeRequest, Claim, ClaimRequest, CreateRequest, Inspection, Pool},
};

use super::{ApiState, control::pools as control};
use crate::error::Result;

pub(crate) async fn create(
    state: ApiState,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Inspection>> {
    state.call(control::Create { request }).await.map(Json)
}

pub(crate) async fn list(state: ApiState) -> Result<Json<Vec<Pool>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Inspection>> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn mutate(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ChangeRequest>,
) -> Result<Json<Pool>> {
    state
        .call(control::Change { target, request })
        .await
        .map(Json)
}

pub(crate) async fn claim(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ClaimRequest>,
) -> Result<Json<Claim>> {
    state
        .call(control::Claim { target, request })
        .await
        .map(Json)
}

pub(crate) async fn inspect_claim(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Claim>> {
    state.call(control::ClaimStatus { target }).await.map(Json)
}

pub(crate) async fn cancel_claim(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Claim>> {
    state.call(control::ClaimCancel { target }).await.map(Json)
}

pub(crate) async fn release(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ClaimRelease>,
) -> Result<Json<Claim>> {
    state
        .call(control::Release {
            target,
            attempt: request.expected_attempt,
        })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::POOLS, get(list).post(create))
        .route(route::POOL, get(inspect))
        .route(route::POOL_MUTATE, post(mutate))
        .route(route::POOL_CLAIM, post(claim))
        .route(route::CLAIM, get(inspect_claim))
        .route(route::CLAIM_CANCEL, post(cancel_claim))
        .route(route::CLAIM_RELEASE, post(release))
}
