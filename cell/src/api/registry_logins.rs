use axum::{
    Json, Router,
    extract::State,
    routing::{get, post},
};
use cell_registry::RegistryReference;
use serde::{Deserialize, Serialize};

use super::{ApiState, control::registry_logins as control};
use crate::{
    client::route,
    error::{Error, Result},
    store::RegistryLogin,
};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistryLogoutRequest {
    pub registry: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RegistryLogout {
    pub removed: bool,
}

fn normalize(registry: &str) -> Result<String, Error> {
    let invalid = || Error::invalid("invalid registry host");
    if registry.is_empty() || registry.contains(['/', '@']) {
        return Err(invalid());
    }

    let reference: RegistryReference = format!("{registry}/cell/login:latest")
        .parse()
        .map_err(|_| invalid())?;
    Ok(reference.registry().to_owned())
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<RegistryLogin>>, Error> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn put(
    State(state): State<ApiState>,
    Json(mut login): Json<RegistryLogin>,
) -> Result<Json<RegistryLogin>, Error> {
    login.registry = normalize(&login.registry)?;
    cell_model::SECRET_NAME.validate(&login.secret)?;
    state.call(control::Put { login }).await.map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Json(request): Json<RegistryLogoutRequest>,
) -> Result<Json<RegistryLogout>, Error> {
    state
        .call(control::Remove {
            registry: normalize(&request.registry)?,
        })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::REGISTRY_LOGINS, get(list).post(put))
        .route(route::REGISTRY_LOGOUT, post(remove))
}
