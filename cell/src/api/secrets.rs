use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    http::HeaderMap,
    routing::get,
};
use serde_json::Value;

use super::{Action, ApiState, SecretAction};
use crate::{
    domain::{RequestId, SecretReference},
    error::{Error, Result},
    secrets::{self, EXPECTED_HEADER, REQUEST_HEADER},
};

pub(crate) struct Put {
    pub name: String,
    pub request_id: RequestId,
    pub expected: Option<SecretReference>,
    pub value: secrets::Value,
}

pub(crate) async fn put(
    State(state): State<ApiState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, Error> {
    crate::domain::SECRET_NAME.validate(&name)?;
    if !state.secret_key_configured {
        return Err(Error::busy(
            "managed secrets require daemon --secret-key-file",
        ));
    }

    if headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        != Some("application/octet-stream")
    {
        return Err(Error::invalid(
            "secret input requires application/octet-stream",
        ));
    }

    let request_id = header(&headers, REQUEST_HEADER)?
        .ok_or_else(|| Error::invalid("secret request ID is required"))?
        .parse::<RequestId>()
        .map_err(|_| Error::invalid("invalid secret request ID"))?;
    let expected = header(&headers, EXPECTED_HEADER)?
        .map(str::parse)
        .transpose()
        .map_err(|_| Error::invalid("invalid expected secret reference"))?;
    let value = secrets::Value::read_from(body.as_ref())?;
    state
        .call(Action::Secret(SecretAction::Put {
            request: Put {
                name,
                request_id,
                expected,
                value,
            },
        }))
        .await
}

fn header<'a>(headers: &'a HeaderMap, name: &'static str) -> Result<Option<&'a str>, Error> {
    let mut values = headers.get_all(name).iter();
    let value = values.next();
    if values.next().is_some() {
        return Err(Error::invalid("duplicate secret request header"));
    }
    value
        .map(|v| {
            v.to_str()
                .map_err(|_| Error::invalid("invalid secret request header"))
        })
        .transpose()
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Secret(SecretAction::List)).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(name): Path<String>,
) -> Result<Json<Value>, Error> {
    crate::domain::SECRET_NAME.validate(&name)?;
    state.call(Action::Secret(SecretAction::Get { name })).await
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/secrets", get(list))
        .route("/v1/secrets/{name}", get(inspect).post(put))
}
