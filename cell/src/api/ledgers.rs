use std::time::Duration;

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    routing::{get, post},
};
use cell_model::{
    IdempotentRequest, Valid,
    api::route,
    ledger::{
        AppendRequest, Appended, CreateRequest, Ledger, Page, Query as LedgerQuery, Snapshot,
        SnapshotRequest,
    },
};
use cell_store::MAX_READ_WAIT;
use serde::Deserialize;

use super::{ApiState, control::ledgers as control};
use crate::{
    error::Result,
    guest::{GuestCall, GuestReply, attach, decide_waiting},
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Ledger>> {
    state
        .call(control::Create {
            request_id: request.request_id,
            spec: Valid::create(request.spec)?,
        })
        .await
        .map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Ledger>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Ledger>> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Ledger>> {
    state
        .call(control::Remove {
            target,
            request_id: request.request_id,
        })
        .await
        .map(Json)
}

pub(crate) async fn append(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<AppendRequest>,
) -> Result<Json<Appended>> {
    request.encoded()?;
    state
        .call(control::Append { target, request })
        .await
        .map(Json)
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ReadParams {
    from: Option<u64>,
    limit: Option<usize>,

    wait_ms: u64,
}

pub(crate) async fn read(
    State(state): State<ApiState>,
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

pub(crate) async fn snapshot(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<SnapshotRequest>,
) -> Result<Json<Snapshot>> {
    request.encoded()?;
    state
        .call(control::Snapshot { target, request })
        .await
        .map(Json)
}

pub(crate) async fn guest(
    State(state): State<ApiState>,
    Json(call): Json<GuestCall>,
) -> Result<Json<GuestReply>> {
    let reply = decide_waiting(&state.commits, &call, || {
        state.call(control::Guest { call: call.clone() })
    })
    .await?;
    Ok(Json(attach(reply, &state.cluster.attachments).await?))
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::GUEST, post(guest))
        .route(route::LEDGERS, get(list).post(create))
        .route(route::LEDGER, get(inspect))
        .route(route::LEDGER_REMOVE, post(remove))
        .route(route::LEDGER_SNAPSHOT, post(snapshot))
        .route(route::LEDGER_ENTRIES, get(read).post(append))
}
