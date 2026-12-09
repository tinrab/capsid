use std::time::Duration;

use axum::{
    Json,
    extract::{Path, Query},
    routing::{get, post},
};
use capsid_authority::MAX_READ_WAIT;
use capsid_error::Result;
use capsid_guest_gateway::{GuestCall, GuestReply, answer};
use capsid_model::{
    IdempotentRequest,
    access::ObjectKind,
    api::route,
    ledger::{
        AppendRequest, Appended, CreateRequest, Ledger, Page, Query as LedgerQuery, Snapshot,
        SnapshotRequest,
    },
};
use serde::Deserialize;

use crate::{
    ApiState,
    access::{Access, Routes, collection, record},
    control::ledgers as control,
};

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Ledger>> {
    state
        .reply(control::Create {
            request_id: request.request_id,
            spec: request.spec,
        })
        .await
}

async fn list(state: ApiState) -> Result<Json<Vec<Ledger>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Ledger>> {
    state.reply(control::Get { target }).await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Ledger>> {
    state
        .reply(control::Remove {
            target,
            request_id: request.request_id,
        })
        .await
}

async fn append(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<AppendRequest>,
) -> Result<Json<Appended>> {
    request.encoded()?;
    state.reply(control::Append { target, request }).await
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ReadParams {
    from: Option<u64>,
    limit: Option<usize>,

    wait_ms: u64,
}

async fn read(
    state: ApiState,
    Path(target): Path<String>,
    Query(params): Query<ReadParams>,
) -> Result<Json<Page>> {
    let defaults = LedgerQuery::default();
    let query = LedgerQuery {
        from: params.from.unwrap_or(defaults.from),
        limit: params.limit.unwrap_or(defaults.limit),
    };
    let deadline =
        tokio::time::Instant::now() + Duration::from_millis(params.wait_ms).min(MAX_READ_WAIT);
    loop {
        let mut appended = state.commits.any();
        let page = state
            .call(control::Read {
                target: target.clone(),
                query,
            })
            .await?;
        if !page.entries.is_empty() || tokio::time::Instant::now() >= deadline {
            return Ok(Json(page));
        }

        let _ = tokio::time::timeout_at(deadline, appended.changed()).await;
    }
}

async fn snapshot(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<SnapshotRequest>,
) -> Result<Json<Snapshot>> {
    request.encoded()?;
    state.reply(control::Snapshot { target, request }).await
}

async fn guest(state: ApiState, Json(call): Json<GuestCall>) -> Result<Json<GuestReply>> {
    answer(&state.commits, &state.cluster.attachments, &call, || {
        state.call(control::Guest { call: call.clone() })
    })
    .await
    .map(Json)
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::GUEST, Access::Internal, post(guest))
        .route(
            route::LEDGERS,
            collection(ObjectKind::Ledger),
            get(list).post(create),
        )
        .route(route::LEDGER, record(ObjectKind::Ledger), get(inspect))
        .route(
            route::LEDGER_REMOVE,
            record(ObjectKind::Ledger),
            post(remove),
        )
        .route(
            route::LEDGER_SNAPSHOT,
            record(ObjectKind::Ledger),
            post(snapshot),
        )
        .route(
            route::LEDGER_ENTRIES,
            record(ObjectKind::Ledger),
            get(read).post(append),
        )
}
