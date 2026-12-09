use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    access::ObjectKind,
    api::{ClaimRelease, route},
    pool::{ChangeRequest, Claim, ClaimRequest, CreateRequest, Inspection, Pool},
};

use crate::{
    ApiState,
    access::{Routes, collection, pool_claim, record},
    control::pools as control,
};

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Inspection>> {
    state.reply(control::Create { request }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Pool>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Get { target }).await
}

async fn mutate(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ChangeRequest>,
) -> Result<Json<Pool>> {
    state.reply(control::Change { target, request }).await
}

async fn claim(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ClaimRequest>,
) -> Result<Json<Claim>> {
    state.reply(control::Claim { target, request }).await
}

async fn inspect_claim(state: ApiState, Path(target): Path<String>) -> Result<Json<Claim>> {
    state.reply(control::ClaimStatus { target }).await
}

async fn cancel_claim(state: ApiState, Path(target): Path<String>) -> Result<Json<Claim>> {
    state.reply(control::ClaimCancel { target }).await
}

async fn release(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ClaimRelease>,
) -> Result<Json<Claim>> {
    state
        .reply(control::Release {
            target,
            attempt: request.expected_attempt,
        })
        .await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::POOLS,
            collection(ObjectKind::Pool),
            get(list).post(create),
        )
        .route(route::POOL, record(ObjectKind::Pool), get(inspect))
        .route(route::POOL_MUTATE, record(ObjectKind::Pool), post(mutate))
        .route(route::POOL_CLAIM, record(ObjectKind::Pool), post(claim))
        .route(route::CLAIM, pool_claim(), get(inspect_claim))
        .route(route::CLAIM_CANCEL, pool_claim(), post(cancel_claim))
        .route(route::CLAIM_RELEASE, pool_claim(), post(release))
}
