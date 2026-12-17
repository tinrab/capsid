use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    access::ObjectKind,
    api::route,
    oidc::{Provider, ProviderSpec, ProviderUpdate},
};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::oidc as control,
};

async fn create(state: ApiState, Json(spec): Json<ProviderSpec>) -> Result<Json<Provider>> {
    let caller = state.caller()?.clone();
    state.reply(control::Create { caller, spec }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Provider>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Provider>> {
    state.reply(control::Inspect { target }).await
}

async fn update(
    state: ApiState,
    Path(target): Path<String>,
    Json(update): Json<ProviderUpdate>,
) -> Result<Json<Provider>> {
    state.reply(control::Update { target, update }).await
}

async fn remove(state: ApiState, Path(target): Path<String>) -> Result<Json<Provider>> {
    state.reply(control::Remove { target }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::OIDC_PROVIDERS,
            collection(ObjectKind::Oidc),
            get(list).post(create),
        )
        .route(
            route::OIDC_PROVIDER,
            record(ObjectKind::Oidc),
            get(inspect).post(update),
        )
        .route(
            route::OIDC_PROVIDER_REMOVE,
            record(ObjectKind::Oidc),
            post(remove),
        )
}
