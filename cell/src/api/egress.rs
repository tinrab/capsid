use std::{num::NonZeroU64, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    response::Response,
    routing::{get, post},
};
use cell_model::{EgressGrantId, IdempotentRequest, PolicyReference, RequestId, time::UnixMillis};
use serde::Deserialize;

use super::{ApiState, Message, control::egress as control};
use crate::{
    client::route,
    egress::{
        access::{Entry, PutRequest, RemoveRequest},
        grants::{
            CredentialRequest, Grant, Handle, Inspection, OperationFilter, OperationPage, Request,
            Response as Granted,
        },
    },
    error::{Error, Result},
    secrets::HostKey,
    store::ControllerStore,
    versions,
    worker::Worker,
};

const REQUEST_BODY_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) fn local_owner(
    worker: &Worker,
    store: &ControllerStore,
    handle: &Handle,
) -> Result<(), Error> {
    let node = worker.inspect_node()?.id;
    let grant = store.find_egress_grant(handle.grant)?;
    if handle.scope != grant.scope || grant.scope.node != node || grant.scope.cluster.is_some() {
        return Err(Error::denied("local gateway owner denied"));
    }
    Ok(())
}

pub(crate) fn credential_value(
    worker: &Worker,
    store: &ControllerStore,
    key: Option<&HostKey>,
    request: &CredentialRequest,
) -> Result<crate::secrets::Value, Error> {
    if request.version != versions::CLUSTER_PROTOCOL {
        return Err(Error::invalid("unsupported broker credential contract"));
    }

    local_owner(worker, store, &request.handle)?;
    let key = key.ok_or_else(|| Error::busy("broker credential authority unavailable"))?;
    let now = i64::try_from(UnixMillis::now().as_ms())?;
    store
        .egress_credential(&request.handle, request.operation, key, now)
        .map_err(Error::from)
}

async fn input<T: serde::de::DeserializeOwned + Send>(
    state: &ApiState,
    request: axum::extract::Request,
) -> Result<(tokio::sync::OwnedSemaphorePermit, T), Error> {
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
    value: crate::secrets::Value,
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
) -> Result<Response, Error> {
    let (slot, request) = input::<CredentialRequest>(&state, request).await?;
    let value = state
        .control(|reply| Message::EgressCredential { request, reply })
        .await?;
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
) -> Result<Json<Granted>, Error> {
    let (_slot, request) = input::<Request>(&state, request).await?;
    state.call(control::Local { request }).await.map(Json)
}

pub(crate) async fn grant(
    State(state): State<ApiState>,
    Path(id): Path<EgressGrantId>,
) -> Result<Json<Grant>, Error> {
    state.call(control::GetGrant { id }).await.map(Json)
}

pub(crate) async fn revoke(
    State(state): State<ApiState>,
    Path(id): Path<EgressGrantId>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Grant>, Error> {
    state.call(control::Revoke { id, request }).await.map(Json)
}

pub(crate) async fn inspection(
    State(state): State<ApiState>,
    Path(id): Path<EgressGrantId>,
) -> Result<Json<Inspection>, Error> {
    state.call(control::InspectGrant { id }).await.map(Json)
}

pub(crate) async fn status(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Inspection>, Error> {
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
) -> Result<Json<OperationPage>, Error> {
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
) -> Result<Json<Vec<Entry>>, Error> {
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
) -> Result<Json<Entry>, Error> {
    request.definition.validate()?;
    state.call(control::Put { request }).await.map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Entry>, Error> {
    state.call(control::Remove { request }).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(name): Path<String>,
) -> Result<Json<Entry>, Error> {
    state.call(control::Named { name }).await.map(Json)
}

pub(crate) async fn revision(
    State(state): State<ApiState>,
    Path((id, revision)): Path<(uuid::Uuid, NonZeroU64)>,
) -> Result<Json<Entry>, Error> {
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
            "/v1/egress/local",
            post(local).layer(DefaultBodyLimit::max(8192)),
        )
        .route(
            "/v1/egress/credential",
            post(credential).layer(DefaultBodyLimit::max(8192)),
        )
        .route("/v1/egress/grants/{id}", get(grant))
        .route("/v1/instances/{target}/egress", get(status))
        .route("/v1/egress/grants/{id}/inspection", get(inspection))
        .route("/v1/egress/grants/{id}/operations", get(operations))
        .route("/v1/egress/grants/{id}/revoke", post(revoke))
        .route("/v1/egress/names/{name}", get(inspect))
        .route("/v1/egress/revisions/{id}/{revision}", get(revision))
}
