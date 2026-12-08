use axum::{
    Json, Router,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    api::route,
    issuer::{Credential, Issuer, IssuerInspection, PutIssuer, validate_issuer_name},
};

use crate::{ApiState, control::issuers as control};

async fn put(
    state: ApiState,
    Path(name): Path<String>,
    Json(request): Json<PutIssuer>,
) -> Result<Json<Issuer>> {
    validate_issuer_name(&name)?;
    state
        .call(control::Put {
            name,
            spec: request.spec,
        })
        .await
        .map(Json)
}

async fn list(state: ApiState) -> Result<Json<Vec<Issuer>>> {
    state.call(control::List).await.map(Json)
}

async fn inspect(state: ApiState, Path(name): Path<String>) -> Result<Json<IssuerInspection>> {
    validate_issuer_name(&name)?;
    state.call(control::Inspect { name }).await.map(Json)
}

async fn remove(state: ApiState, Path(name): Path<String>) -> Result<Json<Issuer>> {
    validate_issuer_name(&name)?;
    state.call(control::Remove { name }).await.map(Json)
}

async fn credentials(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Vec<Credential>>> {
    state
        .call(control::InstanceCredentials { target })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::ISSUERS, get(list))
        .route(route::ISSUER, get(inspect).post(put))
        .route(route::ISSUER_REMOVE, post(remove))
        .route(route::INSTANCE_CREDENTIALS, get(credentials))
}
