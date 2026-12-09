use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    access::ObjectKind,
    api::route,
    issuer::{Credential, Issuer, IssuerInspection, PutIssuer},
};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::issuers as control,
};

async fn put(
    state: ApiState,
    Path(name): Path<String>,
    Json(request): Json<PutIssuer>,
) -> Result<Json<Issuer>> {
    state
        .reply(control::Put {
            name,
            spec: request.spec,
        })
        .await
}

async fn list(state: ApiState) -> Result<Json<Vec<Issuer>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(name): Path<String>) -> Result<Json<IssuerInspection>> {
    state.reply(control::Inspect { name }).await
}

async fn remove(state: ApiState, Path(name): Path<String>) -> Result<Json<Issuer>> {
    state.reply(control::Remove { name }).await
}

async fn credentials(state: ApiState, Path(target): Path<String>) -> Result<Json<Vec<Credential>>> {
    state.reply(control::InstanceCredentials { target }).await
}

// An issuer wraps an admin secret, so the secret grants cover it.
pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::ISSUERS, collection(ObjectKind::Secret), get(list))
        .route(
            route::ISSUER,
            collection(ObjectKind::Secret),
            get(inspect).post(put),
        )
        .route(
            route::ISSUER_REMOVE,
            collection(ObjectKind::Secret),
            post(remove),
        )
        .route(
            route::INSTANCE_CREDENTIALS,
            record(ObjectKind::Instance),
            get(credentials),
        )
}
