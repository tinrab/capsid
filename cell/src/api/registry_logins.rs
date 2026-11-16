use axum::{
    Json, Router,
    extract::State,
    routing::{get, post},
};
use cell_registry::RegistryReference;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Action, ApiState, RegistryLoginAction};
use crate::{
    error::{Error, Result},
    store::RegistryLogin,
};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub registry: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Logout {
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

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state
        .call(Action::RegistryLogin(RegistryLoginAction::List))
        .await
}

pub(crate) async fn put(
    State(state): State<ApiState>,
    Json(mut login): Json<RegistryLogin>,
) -> Result<Json<Value>, Error> {
    login.registry = normalize(&login.registry)?;
    crate::domain::SECRET_NAME.validate(&login.secret)?;
    state
        .call(Action::RegistryLogin(RegistryLoginAction::Put { login }))
        .await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::RegistryLogin(RegistryLoginAction::Remove {
            registry: normalize(&request.registry)?,
        }))
        .await
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/registry-logins", get(list).post(put))
        .route("/v1/registry-logins/remove", post(remove))
}
