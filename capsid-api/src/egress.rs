use std::{num::NonZeroU64, time::Duration};

use axum::{
    Json,
    body::Bytes,
    extract::{DefaultBodyLimit, FromRequest, Path, Query, Request as HttpRequest},
    http::header::{CACHE_CONTROL, CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use capsid_cluster::egress_authority::SecretBody;
use capsid_egress::{
    access::{Entry, PutRequest, RemoveRequest},
    grants::{
        CredentialRequest, Grant, Inspection, OperationFilter, OperationPage, Request,
        Response as Granted,
    },
};
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{
    EgressGrantId, IdempotentRequest, PolicyReference, RequestId,
    access::ObjectKind,
    api::{CREDENTIAL_VERSION, CREDENTIAL_VERSION_HEADER, route},
};
use serde::{Deserialize, de::DeserializeOwned};
use tokio::{sync::OwnedSemaphorePermit, time};

use crate::{
    ApiState, OCTET_STREAM,
    access::{Access, CLUSTER_WIDE, Routes, collection, record},
    control::egress as control,
};

const REQUEST_BODY_TIMEOUT: Duration = Duration::from_secs(3);

const MAX_FRAME_BYTES: usize = 8192;

async fn input<T: DeserializeOwned + Send>(
    state: &ApiState,
    request: HttpRequest,
) -> Result<(OwnedSemaphorePermit, T)> {
    let slot = net::admit(&state.egress_calls, "gateway authority")?;
    let Json(value) = time::timeout(
        REQUEST_BODY_TIMEOUT,
        Json::<T>::from_request(request, state),
    )
    .await
    .map_err(|_| Error::timed_out("gateway authority frame timed out"))?
    .map_err(|_| Error::invalid("invalid gateway authority frame"))?;
    Ok((slot, value))
}

async fn credential(state: ApiState, request: HttpRequest) -> Result<Response> {
    let (slot, request) = input::<CredentialRequest>(&state, request).await?;
    let value = state.call(control::Credential { request }).await?;
    Ok((
        [
            (CONTENT_TYPE.as_str(), OCTET_STREAM),
            (CACHE_CONTROL.as_str(), "no-store"),
            (CREDENTIAL_VERSION_HEADER, CREDENTIAL_VERSION),
        ],
        Bytes::from_owner(SecretBody::new(value, slot)),
    )
        .into_response())
}

async fn local(state: ApiState, request: HttpRequest) -> Result<Json<Granted>> {
    let (_slot, request) = input::<Request>(&state, request).await?;
    state.reply(control::Local { request }).await
}

async fn grant(state: ApiState, Path(id): Path<EgressGrantId>) -> Result<Json<Grant>> {
    state.reply(control::GetGrant { id }).await
}

async fn revoke(
    state: ApiState,
    Path(id): Path<EgressGrantId>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Grant>> {
    state.reply(control::Revoke { id, request }).await
}

async fn inspection(state: ApiState, Path(id): Path<EgressGrantId>) -> Result<Json<Inspection>> {
    state.reply(control::InspectGrant { id }).await
}

async fn status(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Status { target }).await
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct OperationsPage {
    after: Option<RequestId>,
    state: OperationFilter,
}

async fn operations(
    state: ApiState,
    Path(id): Path<EgressGrantId>,
    Query(page): Query<OperationsPage>,
) -> Result<Json<OperationPage>> {
    state
        .reply(control::Operations {
            id,
            filter: page.state,
            after: page.after,
        })
        .await
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Page {
    after: Option<String>,
}

async fn list(state: ApiState, Query(page): Query<Page>) -> Result<Json<Vec<Entry>>> {
    if page.after.as_ref().is_some_and(|value| value.len() > 64) {
        return Err(Error::invalid("invalid network catalogue cursor"));
    }
    state.reply(control::List { after: page.after }).await
}

async fn put(state: ApiState, Json(request): Json<PutRequest>) -> Result<Json<Entry>> {
    let PutRequest {
        request_id,
        name,
        expected,
        definition,
    } = request;
    state
        .reply(control::Put {
            request_id,
            name,
            expected,
            definition,
        })
        .await
}

async fn remove(state: ApiState, Json(request): Json<RemoveRequest>) -> Result<Json<Entry>> {
    state.reply(control::Remove { request }).await
}

async fn inspect(state: ApiState, Path(name): Path<String>) -> Result<Json<Entry>> {
    state.reply(control::Named { name }).await
}

async fn revision(
    state: ApiState,
    Path((id, revision)): Path<(uuid::Uuid, NonZeroU64)>,
) -> Result<Json<Entry>> {
    state
        .reply(control::Revision {
            reference: PolicyReference { id, revision },
        })
        .await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::EGRESS,
            collection(ObjectKind::Egress),
            get(list).post(put),
        )
        .route(
            route::EGRESS_REMOVE,
            collection(ObjectKind::Egress),
            post(remove),
        )
        .route(
            route::EGRESS_LOCAL,
            Access::Internal,
            post(local).layer(DefaultBodyLimit::max(MAX_FRAME_BYTES)),
        )
        .route(
            route::EGRESS_CREDENTIAL,
            Access::Internal,
            post(credential).layer(DefaultBodyLimit::max(MAX_FRAME_BYTES)),
        )
        .route(route::EGRESS_GRANT, CLUSTER_WIDE, get(grant))
        .route(
            route::INSTANCE_EGRESS,
            record(ObjectKind::Instance),
            get(status),
        )
        .route(
            route::EGRESS_GRANT_INSPECTION,
            CLUSTER_WIDE,
            get(inspection),
        )
        .route(
            route::EGRESS_GRANT_OPERATIONS,
            CLUSTER_WIDE,
            get(operations),
        )
        .route(route::EGRESS_GRANT_REVOKE, CLUSTER_WIDE, post(revoke))
        .route(
            route::EGRESS_NAME,
            collection(ObjectKind::Egress),
            get(inspect),
        )
        .route(
            route::EGRESS_REVISION,
            collection(ObjectKind::Egress),
            get(revision),
        )
}
