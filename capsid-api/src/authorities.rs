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
    ca::{Authority, AuthoritySpec, AuthorityUpdate, Bundle, SignRequest, Signed},
};
use capsid_protocol::identity::{IssueRequest, Issued};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::authorities as control,
};

async fn create(state: ApiState, Json(spec): Json<AuthoritySpec>) -> Result<Json<Authority>> {
    state.reply(control::Create { spec }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Authority>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Authority>> {
    state.reply(control::Inspect { target }).await
}

async fn update(
    state: ApiState,
    Path(target): Path<String>,
    Json(update): Json<AuthorityUpdate>,
) -> Result<Json<Authority>> {
    state.reply(control::Update { target, update }).await
}

async fn rotate(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Authority>> {
    state
        .reply(control::Rotate {
            target,
            request_id: request.request_id,
        })
        .await
}

async fn remove(state: ApiState, Path(target): Path<String>) -> Result<Json<Authority>> {
    state.reply(control::Remove { target }).await
}

async fn issue(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IssueRequest>,
) -> Result<Json<Issued>> {
    state.reply(control::Issue { target, request }).await
}

async fn sign(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<SignRequest>,
) -> Result<Json<Signed>> {
    state.reply(control::Sign { target, request }).await
}

async fn bundle(state: ApiState, Path(target): Path<String>) -> Result<Json<Bundle>> {
    state.reply(control::ReadBundle { target }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::AUTHORITIES,
            collection(ObjectKind::Ca),
            get(list).post(create),
        )
        .route(
            route::AUTHORITY,
            record(ObjectKind::Ca),
            get(inspect).post(update),
        )
        .route(
            route::AUTHORITY_ROTATE,
            record(ObjectKind::Ca),
            post(rotate),
        )
        .route(
            route::AUTHORITY_REMOVE,
            record(ObjectKind::Ca),
            post(remove),
        )
        .route(route::AUTHORITY_BUNDLE, record(ObjectKind::Ca), get(bundle))
        .route(
            route::AUTHORITY_ISSUE,
            record(ObjectKind::Ca).act(),
            post(issue),
        )
        .route(
            route::AUTHORITY_SIGN,
            record(ObjectKind::Ca).act(),
            post(sign),
        )
}
