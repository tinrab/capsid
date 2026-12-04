use std::{num::NonZeroU64, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, FromRequest, Path, Query, Request as HttpRequest},
    http::header::{CACHE_CONTROL, CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use capsid_egress::{
    access::{Entry, PutRequest, RemoveRequest},
    grants::{
        CredentialRequest, Grant, Inspection, OperationFilter, OperationPage, Request,
        Response as Granted,
    },
};
use capsid_error::{Error, Result};
use capsid_host::secret::Value;
use capsid_model::{
    EgressGrantId, IdempotentRequest, PolicyReference, RequestId, Valid,
    api::{CREDENTIAL_VERSION, CREDENTIAL_VERSION_HEADER, route},
};
use serde::{Deserialize, de::DeserializeOwned};
use tokio::sync::OwnedSemaphorePermit;

use super::{ApiState, control::egress as control};

const REQUEST_BODY_TIMEOUT: Duration = Duration::from_secs(3);

const MAX_FRAME_BYTES: usize = 8192;

async fn input<T: DeserializeOwned + Send>(
    state: &ApiState,
    request: HttpRequest,
) -> Result<(OwnedSemaphorePermit, T)> {
    let slot = Arc::clone(&state.egress_calls)
        .try_acquire_owned()
        .map_err(|_| Error::busy("gateway authority capacity exhausted"))?;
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
    value: Value,
    _slot: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for CredentialBody {
    fn as_ref(&self) -> &[u8] {
        self.value.expose()
    }
}

pub(crate) async fn credential(state: ApiState, request: HttpRequest) -> Result<Response> {
    let (slot, request) = input::<CredentialRequest>(&state, request).await?;
    let value = state.call(control::Credential { request }).await?;
    Ok((
        [
            (CONTENT_TYPE.as_str(), "application/octet-stream"),
            (CACHE_CONTROL.as_str(), "no-store"),
            (CREDENTIAL_VERSION_HEADER, CREDENTIAL_VERSION),
        ],
        Bytes::from_owner(CredentialBody { value, _slot: slot }),
    )
        .into_response())
}

pub(crate) async fn local(state: ApiState, request: HttpRequest) -> Result<Json<Granted>> {
    let (_slot, request) = input::<Request>(&state, request).await?;
    state.call(control::Local { request }).await.map(Json)
}

pub(crate) async fn grant(state: ApiState, Path(id): Path<EgressGrantId>) -> Result<Json<Grant>> {
    state.call(control::GetGrant { id }).await.map(Json)
}

pub(crate) async fn revoke(
    state: ApiState,
    Path(id): Path<EgressGrantId>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Grant>> {
    state.call(control::Revoke { id, request }).await.map(Json)
}

pub(crate) async fn inspection(
    state: ApiState,
    Path(id): Path<EgressGrantId>,
) -> Result<Json<Inspection>> {
    state.call(control::InspectGrant { id }).await.map(Json)
}

pub(crate) async fn status(
    state: ApiState,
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
    state: ApiState,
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

pub(crate) async fn list(state: ApiState, Query(page): Query<Page>) -> Result<Json<Vec<Entry>>> {
    if page.after.as_ref().is_some_and(|value| value.len() > 64) {
        return Err(Error::invalid("invalid network catalogue cursor"));
    }
    state
        .call(control::List { after: page.after })
        .await
        .map(Json)
}

pub(crate) async fn put(state: ApiState, Json(request): Json<PutRequest>) -> Result<Json<Entry>> {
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
    state: ApiState,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Entry>> {
    state.call(control::Remove { request }).await.map(Json)
}

pub(crate) async fn inspect(state: ApiState, Path(name): Path<String>) -> Result<Json<Entry>> {
    state.call(control::Named { name }).await.map(Json)
}

pub(crate) async fn revision(
    state: ApiState,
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
            post(local).layer(DefaultBodyLimit::max(MAX_FRAME_BYTES)),
        )
        .route(
            route::EGRESS_CREDENTIAL,
            post(credential).layer(DefaultBodyLimit::max(MAX_FRAME_BYTES)),
        )
        .route(route::EGRESS_GRANT, get(grant))
        .route(route::INSTANCE_EGRESS, get(status))
        .route(route::EGRESS_GRANT_INSPECTION, get(inspection))
        .route(route::EGRESS_GRANT_OPERATIONS, get(operations))
        .route(route::EGRESS_GRANT_REVOKE, post(revoke))
        .route(route::EGRESS_NAME, get(inspect))
        .route(route::EGRESS_REVISION, get(revision))
}
