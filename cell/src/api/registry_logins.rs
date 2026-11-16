use axum::{Json, extract::State, http::StatusCode};
use cell_registry::RegistryReference;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Action, ApiError, ApiState};
use crate::{secrets, store::RegistryLogin};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub registry: String,
}

fn normalize(registry: &str) -> Result<String, ApiError> {
    let invalid = || ApiError(StatusCode::BAD_REQUEST, "invalid registry host".into());
    if registry.is_empty() || registry.contains(['/', '@']) {
        return Err(invalid());
    }

    let reference: RegistryReference = format!("{registry}/cell/login:latest")
        .parse()
        .map_err(|_| invalid())?;
    Ok(reference.registry().to_owned())
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::RegistryLogins).await
}

pub(crate) async fn put(
    State(state): State<ApiState>,
    Json(mut login): Json<RegistryLogin>,
) -> Result<Json<Value>, ApiError> {
    login.registry = normalize(&login.registry)?;
    secrets::validate_name(&login.secret)?;
    state.call(Action::RegistryLoginPut(login)).await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Value>, ApiError> {
    state
        .call(Action::RegistryLoginRemove(normalize(&request.registry)?))
        .await
}
