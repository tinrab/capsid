use std::num::NonZeroU64;

use axum::{
    Json,
    extract::{Path, Query},
    routing::{get, post},
};
use capsid_egress::{
    access::{Entry, PutRequest, RemoveRequest},
    grants::{Grant, Inspection, OperationFilter, OperationPage},
};
use capsid_error::{Error, Result};
use capsid_model::{
    EgressGrantId, IdempotentRequest, PolicyReference, RequestId, access::ObjectKind, api::route,
};
use serde::Deserialize;

use crate::{
    ApiState,
    access::{CLUSTER_WIDE, Routes, collection, record},
    control::egress as control,
};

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
