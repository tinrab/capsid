//! Metadata-only secret management; values are bounded raw request bodies.

use super::{Action, ApiError, ApiState};
use crate::{
    domain::RequestId,
    secrets::{self, EXPECTED_HEADER, REQUEST_HEADER, Reference},
};
use axum::{
    Json,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use serde_json::Value;

pub(super) struct Put {
    pub name: String,
    pub request_id: RequestId,
    pub expected: Option<Reference>,
    pub value: secrets::Value,
}

pub(super) async fn put(
    State(state): State<ApiState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    secrets::validate_name(&name)?;
    if !state.secret_key_configured {
        return Err(ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "managed secrets require daemon --secret-key-file".into(),
        ));
    }
    if headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        != Some("application/octet-stream")
    {
        return Err(ApiError(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "secret input requires application/octet-stream".into(),
        ));
    }
    let request_id = header(&headers, REQUEST_HEADER)?
        .ok_or_else(|| {
            ApiError(
                StatusCode::BAD_REQUEST,
                "secret request ID is required".into(),
            )
        })?
        .parse::<RequestId>()
        .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "invalid secret request ID".into()))?;
    let expected = header(&headers, EXPECTED_HEADER)?
        .map(str::parse)
        .transpose()
        .map_err(|_| {
            ApiError(
                StatusCode::BAD_REQUEST,
                "invalid expected secret reference".into(),
            )
        })?;
    let value = secrets::Value::read_from(body.as_ref())?;
    state
        .call(Action::SecretPut(Put {
            name,
            request_id,
            expected,
            value,
        }))
        .await
}

fn header<'a>(headers: &'a HeaderMap, name: &'static str) -> Result<Option<&'a str>, ApiError> {
    let mut values = headers.get_all(name).iter();
    let value = values.next();
    if values.next().is_some() {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "duplicate secret request header".into(),
        ));
    }
    value
        .map(|v| {
            v.to_str().map_err(|_| {
                ApiError(
                    StatusCode::BAD_REQUEST,
                    "invalid secret request header".into(),
                )
            })
        })
        .transpose()
}

pub(super) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::Secrets).await
}

pub(super) async fn inspect(
    State(state): State<ApiState>,
    Path(name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    secrets::validate_name(&name)?;
    state.call(Action::Secret(name)).await
}
