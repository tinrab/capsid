use std::num::NonZeroU64;

use axum::{
    Json,
    extract::{Path, Query},
    routing::{get, post},
};
use capsid_egress::access::{Entry, PutRequest, RemoveRequest};
use capsid_error::Result;
use capsid_model::{EgressId, PolicyReference, access::ObjectKind, api::route, egress::Status};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::egress as control,
    pages::{Listed, PageQuery},
};

async fn status(state: ApiState, Path(target): Path<String>) -> Result<Json<Status>> {
    state.reply(control::Status { target }).await
}

async fn list(state: ApiState, Query(query): Query<PageQuery>) -> Result<Listed<Entry>> {
    let after = query.after;
    state.call(control::List { after }).await.map(Listed)
}

async fn put(
    state: ApiState,
    Path(name): Path<String>,
    Json(request): Json<PutRequest>,
) -> Result<Json<Entry>> {
    state.reply(control::Put { name, request }).await
}

async fn remove(state: ApiState, Json(request): Json<RemoveRequest>) -> Result<Json<Entry>> {
    state.reply(control::Remove { request }).await
}

async fn inspect(state: ApiState, Path(name): Path<String>) -> Result<Json<Entry>> {
    state.reply(control::Get { name }).await
}

async fn revision(
    state: ApiState,
    Path((id, revision)): Path<(EgressId, NonZeroU64)>,
) -> Result<Json<Entry>> {
    state
        .reply(control::Revision {
            reference: PolicyReference { id, revision },
        })
        .await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::EGRESS, collection(ObjectKind::Egress), get(list))
        .route(
            route::EGRESS_REMOVE,
            collection(ObjectKind::Egress),
            post(remove),
        )
        .route(
            route::INSTANCE_EGRESS,
            record(ObjectKind::Instance),
            get(status),
        )
        .route(
            route::EGRESS_NAME,
            record(ObjectKind::Egress),
            get(inspect).post(put),
        )
        .route(
            route::EGRESS_REVISION,
            collection(ObjectKind::Egress),
            get(revision),
        )
}
