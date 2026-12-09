use axum::{
    Json,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    access::ObjectKind,
    api::{RegistryLogin, RegistryLogout, RegistryLogoutRequest, route},
};

use crate::{
    ApiState,
    access::{Routes, collection},
    control::registry_logins as control,
};

async fn list(state: ApiState) -> Result<Json<Vec<RegistryLogin>>> {
    state.reply(control::List).await
}

async fn put(state: ApiState, Json(login): Json<RegistryLogin>) -> Result<Json<RegistryLogin>> {
    state.reply(control::Put { login }).await
}

async fn remove(
    state: ApiState,
    Json(request): Json<RegistryLogoutRequest>,
) -> Result<Json<RegistryLogout>> {
    state
        .reply(control::Remove {
            registry: request.registry,
        })
        .await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::REGISTRY_LOGINS,
            collection(ObjectKind::Secret),
            get(list).post(put),
        )
        .route(
            route::REGISTRY_LOGOUT,
            collection(ObjectKind::Secret),
            post(remove),
        )
}
