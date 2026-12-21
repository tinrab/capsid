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
    TailQuery, TrimQuery, snapshot_index, snapshot_objects,
};
use capsid_host::net;
use capsid_model::{
    IdempotentRequest, LedgerId, RequestId,
    access::ObjectKind,
    api::route,
    ledger::{Answer, Call, CreateRequest, ForkRequest, Ledger, Writer},
};
use capsid_protocol::guest::REQUEST_HEADER;

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::ledgers as control,
};

// The operator's way to a ledger's sequencer: an attachment to the worker
// that the controller says sequences it now, one per call.
pub(crate) struct Operator {
    pub state: ApiState,
}

impl Operator {
    pub(crate) async fn send(
        &self,
        ledger: LedgerId,
        call: Call,
        bodies: Vec<Vec<u8>>,
    ) -> Result<(Answer, Vec<Vec<u8>>)> {
        let found = self
            .state
            .call(control::Get {
                target: ledger.to_string(),
            })
            .await?;
        let node = found
            .sequencer
            .ok_or_else(|| Error::busy(format!("ledger {} has no sequencer yet", found.name)))?;
        let mut channel = self
            .state
            .cluster
            .attachments
            .open_worker(found.project, node, Operation::Ledger { ledger })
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
    fn call(&self, ledger: LedgerId, call: Call, bodies: Vec<Vec<u8>>) -> Calling<'_> {
        Box::pin(self.send(ledger, call, bodies))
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

fn request_id(headers: &HeaderMap) -> Result<RequestId> {
    Ok(net::header(headers, REQUEST_HEADER, "request ID")?.unwrap_or_else(RequestId::new))
}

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
    Query(query): Query<AppendQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let ledger = ledger(&state, target).await?;
    let request = request_id(&headers)?;
    Ok(ledger.append(request, query, &headers, body).await)
}

async fn read(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<ReadQuery>,
) -> Result<Response> {
    Ok(ledger(&state, target).await?.read(query).await)
}

async fn tail(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<TailQuery>,
) -> Result<Response> {
    Ok(ledger(&state, target).await?.tail(query).await)
}

async fn claim(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<ClaimQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let ledger = ledger(&state, target).await?;
    Ok(ledger.claim(request_id(&headers)?, query).await)
}

async fn release(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<EpochQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let ledger = ledger(&state, target).await?;
    Ok(ledger.release(request_id(&headers)?, query).await)
}

async fn trim(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<TrimQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let ledger = ledger(&state, target).await?;
    Ok(ledger.trim(request_id(&headers)?, query).await)
}

async fn put_snapshot(
    state: ApiState,
    Path((target, index)): Path<(String, u64)>,
    Query(query): Query<EpochQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let ledger = ledger(&state, target).await?;
    let (body, objects) = snapshot_objects(&headers, body).await?;
    let kept = objects.is_some();
    if let Some(objects) = objects {
        state
            .call(control::KeepObjects {
                ledger: ledger.ledger,
                index,
                objects,
            })
            .await?;
    }

    Ok(ledger
        .put_snapshot(request_id(&headers)?, index, query, kept, body)
        .await)
}

async fn fork(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ForkRequest>,
) -> Result<Json<Ledger>> {
    let source = state.call(control::Get { target }).await?;
    Ok(Json(fork::fork(&state, source, request).await?))
}

async fn snapshots(state: ApiState, Path(target): Path<String>) -> Result<Response> {
    Ok(ledger(&state, target).await?.snapshots().await)
}

async fn get_snapshot(
    state: ApiState,
    Path((target, index)): Path<(String, String)>,
) -> Result<Response> {
    let index = snapshot_index(&index)?;
    Ok(ledger(&state, target).await?.get_snapshot(index).await)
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
            route::LEDGER_REMOVE,
            record(ObjectKind::Ledger),
            post(remove),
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
