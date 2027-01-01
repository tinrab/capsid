mod fork;

use std::sync::Arc;

use axum::{
    Json,
    body::Body,
    extract::{Path, Query},
    http::HeaderMap,
    response::Response,
    routing::{get, post},
};
use capsid_attachment::{Operation, ledger as attachment};
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_guest_gateway::ledgers::{
    AppendQuery, Calling, ClaimQuery, EpochQuery, Ledger as Calls, LedgerCalls, ReadQuery,
    ShardQuery, TrimQuery, Unwritten, snapshot_index, snapshot_objects,
};
use capsid_model::{
    IdempotentRequest, LedgerId,
    access::ObjectKind,
    api::route,
    ledger::{
        Answer, Call, CreateRequest, ForkRequest, Ledger, LedgerStatus, SetRequest, Shard,
        ShardState, ShardStatus, Writer,
    },
};
use serde::Deserialize;

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::ledgers as control,
};

// The operator's way to a shard's sequencer: an attachment to the worker
// that the controller says sequences it now, one per call.
pub(crate) struct Operator {
    pub state: ApiState,
}

impl Operator {
    pub(crate) async fn send(
        &self,
        ledger: LedgerId,
        number: u32,
        call: Call,
        bodies: Vec<Vec<u8>>,
    ) -> Result<(Answer, Vec<Vec<u8>>)> {
        let shard = self
            .state
            .call(control::FindShard { ledger, number })
            .await?;
        if shard.state == ShardState::Lost {
            return Err(Error::conflict(format!(
                "ledger {} is lost: every worker that kept its entries is gone",
                shard.label()
            )));
        }

        let node = shard
            .sequencer
            .ok_or_else(|| Error::busy(format!("ledger {} has no sequencer yet", shard.label())))?;
        let mut channel = self
            .state
            .cluster
            .attachments
            .open_worker(shard.project, node, Operation::Ledger { shard: shard.id })
            .await?;
        // A call that the worker dropped may or may not have gone in, so the
        // client retries it with its request ID.
        attachment::call(&mut channel, &call, &bodies)
            .await
            .map_err(|error| match error.category() {
                Category::Internal => {
                    Error::timed_out("the ledger's worker dropped the call; its outcome is unknown")
                        .with_source(error)
                }
                _ => error,
            })
    }
}

impl LedgerCalls for Operator {
    fn call(&self, ledger: LedgerId, shard: u32, call: Call, bodies: Vec<Vec<u8>>) -> Calling<'_> {
        Box::pin(self.send(ledger, shard, call, bodies))
    }
}

async fn ledger(state: &ApiState, target: String) -> Result<Calls> {
    let found = state.call(control::Get { target }).await?;
    Ok(Calls {
        calls: Arc::new(Operator {
            state: state.clone(),
        }),
        ledger: found.id,
        writer: Writer::Operator,
    })
}

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Ledger>> {
    state.reply(control::Create { request }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<LedgerStatus>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<LedgerStatus>> {
    state.reply(control::Status { target }).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ShardsQuery {
    // The number of the last shard of the page before.
    after: Option<u32>,
}

async fn shards(
    state: ApiState,
    Path(target): Path<String>,
    Query(ShardsQuery { after }): Query<ShardsQuery>,
) -> Result<Json<Vec<ShardStatus>>> {
    let ledger = state.call(control::Get { target }).await?.id;
    state.reply(control::ListShards { ledger, after }).await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Ledger>> {
    state.reply(control::Remove { target, request }).await
}

async fn set(
    state: ApiState,
    Path(target): Path<String>,
    Json(change): Json<SetRequest>,
) -> Result<Json<Ledger>> {
    state.reply(control::Set { target, change }).await
}

async fn reopen(
    state: ApiState,
    Path(target): Path<String>,
    Query(ShardQuery { shard }): Query<ShardQuery>,
) -> Result<Json<Shard>> {
    state.reply(control::Reopen { target, shard }).await
}

async fn append(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<AppendQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, Unwritten> {
    let ledger = ledger(&state, target).await?;
    ledger.append(query, &headers, body).await
}

async fn read(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<ReadQuery>,
) -> Result<Response> {
    ledger(&state, target).await?.read(query).await
}

async fn tail(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<ShardQuery>,
) -> Result<Response> {
    ledger(&state, target).await?.tail(query).await
}

async fn claim(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<ClaimQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, Unwritten> {
    let ledger = ledger(&state, target).await?;
    ledger.claim(query, &headers, body).await
}

async fn release(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<EpochQuery>,
    headers: HeaderMap,
) -> Result<Response, Unwritten> {
    ledger(&state, target).await?.release(query, &headers).await
}

async fn trim(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<TrimQuery>,
) -> Result<Response, Unwritten> {
    ledger(&state, target).await?.trim(query).await
}

async fn put_snapshot(
    state: ApiState,
    Path((target, index)): Path<(String, u64)>,
    Query(query): Query<EpochQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, Unwritten> {
    let ledger = ledger(&state, target).await?;
    let (body, objects) = snapshot_objects(&headers, body).await?;
    let kept = objects.is_some();
    if let Some(objects) = objects {
        state
            .call(control::KeepObjects {
                ledger: ledger.ledger,
                shard: query.shard,
                index,
                objects,
            })
            .await?;
    }

    ledger
        .put_snapshot(index, query, kept, &headers, body)
        .await
}

async fn fork(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ForkRequest>,
) -> Result<Json<Ledger>> {
    let source = state.call(control::Get { target }).await?;
    Ok(Json(fork::fork(&state, source, request).await?))
}

async fn snapshots(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<ShardQuery>,
) -> Result<Response> {
    ledger(&state, target).await?.snapshots(query).await
}

async fn get_snapshot(
    state: ApiState,
    Path((target, index)): Path<(String, String)>,
    Query(query): Query<ShardQuery>,
) -> Result<Response> {
    let index = snapshot_index(&index)?;
    let ledger = ledger(&state, target).await?;
    ledger.get_snapshot(query, index).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::LEDGERS,
            collection(ObjectKind::Ledger),
            get(list).post(create),
        )
        .route(route::LEDGER, record(ObjectKind::Ledger), get(inspect))
        .route(
            route::LEDGER_SHARDS,
            record(ObjectKind::Ledger),
            get(shards),
        )
        .route(
            route::LEDGER_REMOVE,
            record(ObjectKind::Ledger),
            post(remove),
        )
        .route(route::LEDGER_SET, record(ObjectKind::Ledger), post(set))
        .route(
            route::LEDGER_REOPEN,
            record(ObjectKind::Ledger),
            post(reopen),
        )
        .route(
            route::LEDGER_ENTRIES,
            record(ObjectKind::Ledger),
            get(read).post(append),
        )
        .route(route::LEDGER_TAIL, record(ObjectKind::Ledger), get(tail))
        .route(route::LEDGER_CLAIM, record(ObjectKind::Ledger), post(claim))
        .route(
            route::LEDGER_RELEASE,
            record(ObjectKind::Ledger),
            post(release),
        )
        .route(route::LEDGER_TRIM, record(ObjectKind::Ledger), post(trim))
        .route(route::LEDGER_FORK, record(ObjectKind::Ledger), post(fork))
        .route(
            route::LEDGER_SNAPSHOTS,
            record(ObjectKind::Ledger),
            get(snapshots),
        )
        .route(
            route::LEDGER_SNAPSHOT,
            record(ObjectKind::Ledger),
            get(get_snapshot).put(put_snapshot),
        )
}
