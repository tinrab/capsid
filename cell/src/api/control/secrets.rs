//! Managed secrets.
use super::Owners;
use crate::api::{Action, ApiError, encode};
use axum::http::StatusCode;
use serde_json::Value;

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
    let Owners {
        store, secret_key, ..
    } = owners;
    match action {
        Action::SecretPut(request) => {
            let key = secret_key.ok_or_else(|| {
                ApiError(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "managed secrets require daemon --secret-key-file".into(),
                )
            })?;
            encode(store.put_secret(
                request.request_id,
                key,
                &request.name,
                request.expected,
                request.value.expose(),
            )?)
        }
        Action::Secrets => encode(store.secrets()?),
        Action::Secret(name) => encode(
            store
                .secret(&name)?
                .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "secret not found".into()))?,
        ),
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
