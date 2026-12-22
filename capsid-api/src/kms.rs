use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest,
    access::ObjectKind,
    api::route,
    kms::{Answer, KeySpec, KeyUpdate, KmsKey, Operation},
};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::kms as control,
};

async fn create(state: ApiState, Json(spec): Json<KeySpec>) -> Result<Json<KmsKey>> {
    state.reply(control::Create { spec }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<KmsKey>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<KmsKey>> {
    state.reply(control::Get { target }).await
}

async fn update(
    state: ApiState,
    Path(target): Path<String>,
    Json(update): Json<KeyUpdate>,
) -> Result<Json<KmsKey>> {
    state.reply(control::Update { target, update }).await
}

async fn rotate(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<KmsKey>> {
    state
        .reply(control::Rotate {
            target,
            request_id: request.request_id,
        })
        .await
}

async fn remove(state: ApiState, Path(target): Path<String>) -> Result<Json<KmsKey>> {
    state.reply(control::Remove { target }).await
}

async fn operate(
    state: ApiState,
    Path(target): Path<String>,
    Json(operation): Json<Operation>,
) -> Result<Json<Answer>> {
    state.reply(control::Use { target, operation }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::KMS_KEYS,
            collection(ObjectKind::Kms),
            get(list).post(create),
        )
        .route(
            route::KMS_KEY,
            record(ObjectKind::Kms),
            get(inspect).post(update),
        )
        .route(route::KMS_KEY_ROTATE, record(ObjectKind::Kms), post(rotate))
        .route(route::KMS_KEY_REMOVE, record(ObjectKind::Kms), post(remove))
        .route(
            route::KMS_KEY_USE,
            record(ObjectKind::Kms).act(),
            post(operate),
        )
}
