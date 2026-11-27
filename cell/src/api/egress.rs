use std::{num::NonZeroU64, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    response::Response,
    routing::{get, post},
};
use cell_model::{EgressGrantId, IdempotentRequest, PolicyReference, RequestId, Valid, api::route};
use serde::Deserialize;

use super::{ApiState, control::egress as control};
use crate::{
    egress::{
        access::{Entry, PutRequest, RemoveRequest},
        grants::{
            CredentialRequest, Grant, Inspection, OperationFilter, OperationPage, Request,
            Response as Granted,
        },
    },
    error::{Error, Result},
    secrets,
};

const REQUEST_BODY_TIMEOUT: Duration = Duration::from_secs(3);

async fn input<T: serde::de::DeserializeOwned + Send>(
    state: &ApiState,
    request: axum::extract::Request,
) -> Result<(tokio::sync::OwnedSemaphorePermit, T)> {
    let slot = Arc::clone(&state.egress_calls)
        .try_acquire_owned()
        .map_err(|_| Error::busy("gateway authority capacity exhausted"))?;
    use axum::extract::FromRequest as _;
    let Json(value) = tokio::time::timeout(
        REQUEST_BODY_TIMEOUT,
        Json::<T>::from_request(request, state),
    )
    .await
    .map_err(|_| Error::timed_out("gateway authority frame timed out"))?
    .map_err(|_| Error::invalid("invalid gateway authority frame"))?;
    Ok((slot, value))
}

struct CredentialBody {
    value: secrets::Value,
    _slot: tokio::sync::OwnedSemaphorePermit,
}

impl AsRef<[u8]> for CredentialBody {
    fn as_ref(&self) -> &[u8] {
        self.value.expose()
    }
}

pub(crate) async fn credential(
    State(state): State<ApiState>,
    request: axum::extract::Request,
) -> Result<Response> {
    let (slot, request) = input::<CredentialRequest>(&state, request).await?;
    let value = state.call(control::Credential { request }).await?;
    use axum::response::IntoResponse as _;
    Ok((
        [
            ("content-type", "application/octet-stream"),
            ("cache-control", "no-store"),
            ("x-cell-credential-version", "1"),
        ],
        Bytes::from_owner(CredentialBody { value, _slot: slot }),
    )
        .into_response())
}

pub(crate) async fn local(
    State(state): State<ApiState>,
    request: axum::extract::Request,
) -> Result<Json<Granted>> {
    let (_slot, request) = input::<Request>(&state, request).await?;
    state.call(control::Local { request }).await.map(Json)
}

pub(crate) async fn grant(
    State(state): State<ApiState>,
    Path(id): Path<EgressGrantId>,
) -> Result<Json<Grant>> {
    state.call(control::GetGrant { id }).await.map(Json)
}

pub(crate) async fn revoke(
    State(state): State<ApiState>,
    Path(id): Path<EgressGrantId>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Grant>> {
    state.call(control::Revoke { id, request }).await.map(Json)
}

pub(crate) async fn inspection(
    State(state): State<ApiState>,
    Path(id): Path<EgressGrantId>,
) -> Result<Json<Inspection>> {
    state.call(control::InspectGrant { id }).await.map(Json)
}

pub(crate) async fn status(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Inspection>> {
    state.call(control::Status { target }).await.map(Json)
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct OperationsPage {
    after: Option<RequestId>,
    state: OperationFilter,
}

pub(crate) async fn operations(
    State(state): State<ApiState>,
    Path(id): Path<EgressGrantId>,
    Query(page): Query<OperationsPage>,
) -> Result<Json<OperationPage>> {
    state
        .call(control::Operations {
            id,
            filter: page.state,
            after: page.after,
        })
        .await
        .map(Json)
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Page {
    after: Option<String>,
}

pub(crate) async fn list(
    State(state): State<ApiState>,
    Query(page): Query<Page>,
) -> Result<Json<Vec<Entry>>> {
    if page.after.as_ref().is_some_and(|value| value.len() > 64) {
        return Err(Error::invalid("invalid network catalogue cursor"));
    }
    state
        .call(control::List { after: page.after })
        .await
        .map(Json)
}

pub(crate) async fn put(
    State(state): State<ApiState>,
    Json(request): Json<PutRequest>,
) -> Result<Json<Entry>> {
    let PutRequest {
        request_id,
        name,
        expected,
        definition,
    } = request;
    state
        .call(control::Put {
            request_id,
            name,
            expected,
            definition: Valid::create(definition)?,
        })
        .await
        .map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Entry>> {
    state.call(control::Remove { request }).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(name): Path<String>,
) -> Result<Json<Entry>> {
    state.call(control::Named { name }).await.map(Json)
}

pub(crate) async fn revision(
    State(state): State<ApiState>,
    Path((id, revision)): Path<(uuid::Uuid, NonZeroU64)>,
) -> Result<Json<Entry>> {
    state
        .call(control::Revision {
            reference: PolicyReference { id, revision },
        })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::EGRESS, get(list).post(put))
        .route(route::EGRESS_REMOVE, post(remove))
        .route(
            route::EGRESS_LOCAL,
            post(local).layer(DefaultBodyLimit::max(8192)),
        )
        .route(
            route::EGRESS_CREDENTIAL,
            post(credential).layer(DefaultBodyLimit::max(8192)),
        )
        .route(route::EGRESS_GRANT, get(grant))
        .route(route::INSTANCE_EGRESS, get(status))
        .route(route::EGRESS_GRANT_INSPECTION, get(inspection))
        .route(route::EGRESS_GRANT_OPERATIONS, get(operations))
        .route(route::EGRESS_GRANT_REVOKE, post(revoke))
        .route(route::EGRESS_NAME, get(inspect))
        .route(route::EGRESS_REVISION, get(revision))
}
