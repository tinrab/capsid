use axum::{
    Json, Router,
    body::Bytes,
    extract::Path,
    http::HeaderMap,
    routing::{get, post},
};
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId,
    api::{SECRET_EXPECTED_HEADER, SECRET_REQUEST_HEADER, SecretMetadata, route},
};

use crate::{ApiState, control::secrets as control};

pub(crate) async fn put(
    state: ApiState,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<SecretMetadata>> {
    capsid_model::SECRET_NAME.validate(&name)?;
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

    let request_id = header(&headers, SECRET_REQUEST_HEADER)?
        .ok_or_else(|| Error::invalid("secret request ID is required"))?
        .parse::<RequestId>()
        .map_err(|_| Error::invalid("invalid secret request ID"))?;
    let expected = header(&headers, SECRET_EXPECTED_HEADER)?
        .map(str::parse)
        .transpose()
        .map_err(|_| Error::invalid("invalid expected secret reference"))?;
    let value = capsid_host::secret::Value::read_from(body.as_ref())?;
    state
        .call(control::Put {
            name,
            request_id,
            expected,
            value,
        })
        .await
        .map(Json)
}

fn header<'a>(headers: &'a HeaderMap, name: &'static str) -> Result<Option<&'a str>> {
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

pub(crate) async fn list(state: ApiState) -> Result<Json<Vec<SecretMetadata>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    state: ApiState,
    Path(name): Path<String>,
) -> Result<Json<SecretMetadata>> {
    capsid_model::SECRET_NAME.validate(&name)?;
    state.call(control::Get { name }).await.map(Json)
}

async fn remove(state: ApiState, Path(name): Path<String>) -> Result<Json<SecretMetadata>> {
    state.call(control::Remove { name }).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::SECRETS, get(list))
        .route(route::SECRET, get(inspect).post(put))
        .route(route::SECRET_REMOVE, post(remove))
}
