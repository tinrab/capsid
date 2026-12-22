use axum::{
    Json,
    body::Bytes,
    extract::Path,
    http::{HeaderMap, header},
    routing::{get, post},
};
use capsid_core::OCTET_STREAM;
use capsid_error::{Error, Result};
use capsid_host::{net, secret};
use capsid_model::{
    access::ObjectKind,
    api::{
        SECRET_EXPECTED_HEADER, SECRET_REQUEST_HEADER, SecretInspection, SecretMetadata,
        SecretShareRequest, route,
    },
};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::secrets as control,
};

async fn put(
    state: ApiState,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<SecretMetadata>> {
    let content_type: Option<String> = net::header(&headers, header::CONTENT_TYPE, "Content-Type")?;
    if content_type.as_deref() != Some(OCTET_STREAM) {
        return Err(Error::invalid(
            "secret input requires application/octet-stream",
        ));
    }

    let request_id = net::header(&headers, SECRET_REQUEST_HEADER, "secret request ID")?
        .ok_or_else(|| Error::invalid("secret request ID is required"))?;
    let expected = net::header(
        &headers,
        SECRET_EXPECTED_HEADER,
        "expected secret reference",
    )?;
    let value = secret::Value::read_from(body.as_ref())?;
    state
        .reply(control::Put {
            name,
            request_id,
            expected,
            value,
        })
        .await
}

async fn list(state: ApiState) -> Result<Json<Vec<SecretMetadata>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(name): Path<String>) -> Result<Json<SecretInspection>> {
    state.reply(control::Get { name }).await
}

async fn remove(state: ApiState, Path(name): Path<String>) -> Result<Json<SecretMetadata>> {
    state.reply(control::Remove { name }).await
}

async fn share(
    state: ApiState,
    Path(name): Path<String>,
    Json(request): Json<SecretShareRequest>,
) -> Result<Json<SecretMetadata>> {
    state
        .reply(control::Share {
            name,
            shared: request.shared,
        })
        .await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::SECRETS, collection(ObjectKind::Secret), get(list))
        .route(
            route::SECRET,
            record(ObjectKind::Secret),
            get(inspect).put(put),
        )
        .route(
            route::SECRET_REMOVE,
            record(ObjectKind::Secret),
            post(remove),
        )
        .route(route::SECRET_SHARE, record(ObjectKind::Secret), post(share))
}
