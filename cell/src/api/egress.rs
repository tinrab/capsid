//! Administrator-only restricted-network catalogue operations.

use super::{Action, ApiError, ApiState, Message};
use crate::{
    domain::{EgressGrantId, RequestId},
    egress::{
        access::{PutRequest, Reference, RemoveRequest},
        grants::{CredentialRequest, Handle, OperationFilter, Request, RevokeRequest},
    },
    host,
    secrets::HostKey,
    store::ControllerStore,
    versions,
    worker::Worker,
};
use axum::{
    Json,
    body::Bytes,
    extract::{Path, Query, State},
    http::StatusCode,
    response::Response,
};
use serde::Deserialize;
use serde_json::Value;
use std::{io, num::NonZeroU64, sync::Arc, time::Duration};

pub(super) fn local_owner(
    worker: &Worker,
    store: &ControllerStore,
    handle: &Handle,
) -> Result<(), ApiError> {
    let node = worker.inspect_node()?.id;
    let grant = store.egress_grant(handle.grant)?;
    if handle.scope != grant.scope || grant.scope.node != node || grant.scope.cluster.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "local gateway owner denied",
        )
        .into());
    }
    Ok(())
}

pub(super) fn credential_value(
    worker: &Worker,
    store: &ControllerStore,
    key: Option<&HostKey>,
    request: &CredentialRequest,
) -> Result<crate::secrets::Value, ApiError> {
    if request.version != versions::CLUSTER {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "unsupported broker credential contract".into(),
        ));
    }
    local_owner(worker, store, &request.handle)?;
    let key = key.ok_or_else(|| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "broker credential authority unavailable".into(),
        )
    })?;
    let now = i64::try_from(host::unix_millis()?).map_err(io::Error::other)?;
    store
        .egress_credential(&request.handle, request.operation, key, now)
        .map_err(ApiError::from)
}

async fn input<T: serde::de::DeserializeOwned + Send>(
    state: &ApiState,
    request: axum::extract::Request,
) -> Result<(tokio::sync::OwnedSemaphorePermit, T), ApiError> {
    let slot = Arc::clone(&state.egress_calls)
        .try_acquire_owned()
        .map_err(|_| {
            ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "gateway authority capacity exhausted".into(),
            )
        })?;
    use axum::extract::FromRequest as _;
    let Json(value) = tokio::time::timeout(
        Duration::from_secs(3),
        Json::<T>::from_request(request, state),
    )
    .await
    .map_err(|_| {
        ApiError(
            StatusCode::REQUEST_TIMEOUT,
            "gateway authority frame timed out".into(),
        )
    })?
    .map_err(|_| {
        ApiError(
            StatusCode::BAD_REQUEST,
            "invalid gateway authority frame".into(),
        )
    })?;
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

pub(super) async fn credential(
    State(state): State<ApiState>,
    request: axum::extract::Request,
) -> Result<Response, ApiError> {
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

pub(super) async fn local(
    State(state): State<ApiState>,
    request: axum::extract::Request,
) -> Result<Json<Value>, ApiError> {
    let (_slot, request) = input::<Request>(&state, request).await?;
    state.call(Action::EgressLocal(Box::new(request))).await
}

pub(super) async fn grant(
    State(state): State<ApiState>,
    Path(id): Path<EgressGrantId>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::EgressGrant(id)).await
}

pub(super) async fn revoke(
    State(state): State<ApiState>,
    Path(id): Path<EgressGrantId>,
    Json(request): Json<RevokeRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::EgressRevoke(id, request)).await
}

pub(super) async fn inspection(
    State(state): State<ApiState>,
    Path(id): Path<EgressGrantId>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::EgressInspection(id)).await
}

pub(super) async fn status(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::EgressStatus(target)).await
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct OperationsPage {
    after: Option<RequestId>,
    state: OperationFilter,
}

pub(super) async fn operations(
    State(state): State<ApiState>,
    Path(id): Path<EgressGrantId>,
    Query(page): Query<OperationsPage>,
) -> Result<Json<Value>, ApiError> {
    state
        .call(Action::EgressOperations(id, page.state, page.after))
        .await
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Page {
    after: Option<String>,
}

pub(super) async fn list(
    State(state): State<ApiState>,
    Query(page): Query<Page>,
) -> Result<Json<Value>, ApiError> {
    if page.after.as_ref().is_some_and(|value| value.len() > 64) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid network catalogue cursor".into(),
        ));
    }
    state.call(Action::EgressList(page.after)).await
}

pub(super) async fn put(
    State(state): State<ApiState>,
    Json(request): Json<PutRequest>,
) -> Result<Json<Value>, ApiError> {
    request.definition.validate()?;
    state.call(Action::EgressPut(request)).await
}

pub(super) async fn remove(
    State(state): State<ApiState>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::EgressRemove(request)).await
}

pub(super) async fn inspect(
    State(state): State<ApiState>,
    Path(name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::EgressNamed(name)).await
}

pub(super) async fn revision(
    State(state): State<ApiState>,
    Path((id, revision)): Path<(uuid::Uuid, NonZeroU64)>,
) -> Result<Json<Value>, ApiError> {
    state
        .call(Action::EgressRevision(Reference { id, revision }))
        .await
}
