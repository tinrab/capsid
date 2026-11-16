use std::time::Duration;

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::Value;

use super::{Action, ApiState, LedgerAction};
use crate::{
    domain::IdempotentRequest,
    error::{Error, Result},
    guest::{GuestCall, attach, decide_waiting},
    ledger::{
        AppendRequest, CreateRequest, MAX_READ_WAIT, Page, Query as LedgerQuery, SnapshotRequest,
    },
};

pub(crate) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, Error> {
    request.spec.validate()?;
    state
        .call(Action::Ledger(LedgerAction::Create { request }))
        .await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Ledger(LedgerAction::List)).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Ledger(LedgerAction::Get { target }))
        .await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Ledger(LedgerAction::Remove {
            target,
            request_id: request.request_id,
        }))
        .await
}

pub(crate) async fn append(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<AppendRequest>,
) -> Result<Json<Value>, Error> {
    request.encoded()?;
    state
        .call(Action::Ledger(LedgerAction::Append { target, request }))
        .await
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
) -> Result<Json<Value>, Error> {
    let defaults = LedgerQuery::default();
    let query = LedgerQuery {
        from: params.from.unwrap_or(defaults.from),
        limit: params.limit.unwrap_or(defaults.limit),
    };
    let deadline =
        tokio::time::Instant::now() + Duration::from_millis(params.wait_ms).min(MAX_READ_WAIT);
    loop {
        let mut appended = state.commits.any();
        let reply = state
            .call(Action::Ledger(LedgerAction::Read {
                target: target.clone(),
                query,
            }))
            .await?;
        let page: Page = serde_json::from_value(reply.0.clone())
            .map_err(|error| Error::internal("invalid ledger page").with_source(error))?;
        if !page.entries.is_empty() || tokio::time::Instant::now() >= deadline {
            return Ok(reply);
        }

        let _ = tokio::time::timeout_at(deadline, appended.changed()).await;
    }
}

pub(crate) async fn snapshot(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<SnapshotRequest>,
) -> Result<Json<Value>, Error> {
    request.encoded()?;
    state
        .call(Action::Ledger(LedgerAction::Snapshot { target, request }))
        .await
}

pub(crate) async fn guest(
    State(state): State<ApiState>,
    Json(call): Json<GuestCall>,
) -> Result<Json<Value>, Error> {
    let reply = decide_waiting(&state.commits, &call, || async {
        let Json(reply) = state
            .call(Action::Ledger(LedgerAction::Guest { call: call.clone() }))
            .await?;
        Ok::<_, Error>(serde_json::from_value(reply)?)
    })
    .await?;
    let reply = attach(reply, &state.cluster.attachments).await?;
    Ok(Json(serde_json::to_value(reply)?))
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/guest", post(guest))
        .route("/v1/ledgers", get(list).post(create))
        .route("/v1/ledgers/{target}", get(inspect))
        .route("/v1/ledgers/{target}/remove", post(remove))
        .route("/v1/ledgers/{target}/snapshot", post(snapshot))
        .route("/v1/ledgers/{target}/entries", get(read).post(append))
}
