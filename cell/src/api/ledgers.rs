//! Ledger resource boundary. Operators append as `Writer::Operator`.

use super::*;
use crate::guest::{GuestCall, attach, decide_waiting};
use crate::ledger::{
    AppendRequest, CreateRequest, Page, Query as LedgerQuery, RemoveRequest, SnapshotRequest,
    commits,
};

/// Longest a read waits for new entries.
const MAX_WAIT: Duration = Duration::from_secs(30);

pub(super) async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, ApiError> {
    request.spec.validate()?;
    state.call(Action::LedgerCreate(request)).await
}

pub(super) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::Ledgers).await
}

pub(super) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Ledger(target)).await
}

pub(super) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Value>, ApiError> {
    state
        .call(Action::LedgerRemove(target, request.request_id))
        .await
}

pub(super) async fn append(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<AppendRequest>,
) -> Result<Json<Value>, ApiError> {
    request.encoded()?;
    state.call(Action::LedgerAppend(target, request)).await
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct ReadParams {
    from: Option<u64>,
    limit: Option<usize>,
    /// Wait up to this long for entries at `from` when none are committed yet.
    wait_millis: u64,
}

pub(super) async fn read(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Query(params): Query<ReadParams>,
) -> Result<Json<Value>, ApiError> {
    let defaults = LedgerQuery::default();
    let query = LedgerQuery {
        from: params.from.unwrap_or(defaults.from),
        limit: params.limit.unwrap_or(defaults.limit),
    };
    let deadline =
        tokio::time::Instant::now() + Duration::from_millis(params.wait_millis).min(MAX_WAIT);
    loop {
        let mut commits = commits();
        let reply = state
            .call(Action::LedgerRead(target.clone(), query))
            .await?;
        let page: Page = serde_json::from_value(reply.0.clone())
            .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
        if !page.entries.is_empty() || tokio::time::Instant::now() >= deadline {
            return Ok(reply);
        }
        let _ = tokio::time::timeout_at(deadline, commits.changed()).await;
    }
}

pub(super) async fn snapshot(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<SnapshotRequest>,
) -> Result<Json<Value>, ApiError> {
    request.encoded()?;
    state.call(Action::LedgerSnapshot(target, request)).await
}

/// Guest calls relayed by this daemon's guest gateway.
pub(super) async fn guest(
    State(state): State<ApiState>,
    Json(call): Json<GuestCall>,
) -> Result<Json<Value>, ApiError> {
    let reply = decide_waiting(call.wait_millis, || async {
        let Json(reply) = state.call(Action::Guest(call.clone())).await?;
        Ok::<_, ApiError>(serde_json::from_value(reply).map_err(io::Error::other)?)
    })
    .await?;
    let reply = attach(reply, &state.cluster.attachments).await?;
    Ok(Json(serde_json::to_value(reply).map_err(io::Error::other)?))
}
