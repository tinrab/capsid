use std::{collections::BTreeSet, sync::Arc, time::Duration};

use axum::{
    Json,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use capsid_core::units::{KIB, bytes_usize};
use capsid_error::{Error, Result};
use capsid_host::boot_time;
use capsid_model::{
    Name, Valid,
    guest_api::BoundLedger,
    ledger::{
        Access, AssignedShards, AssignmentRequest, Binding, CreateShardsRequest, ListedShard,
        MAX_ASSIGNMENT_WAIT_MS, MAX_NEW_SHARDS, MAX_WAIT_MS, ReaderReport, ShardList, Writer,
    },
};
use serde::Deserialize;

use crate::{
    GuestOperation,
    gateway::{
        Context, ask,
        request::{Parameters, deadline, json_body, long_poll, parameters},
    },
    ledgers::{
        AppendQuery, ClaimQuery, EndQuery, EpochQuery, Ledger, ReadQuery, ShardQuery, TrimQuery,
        Unwritten, snapshot_index, snapshot_objects,
    },
};

// Room for the notes of as many shards as one request creates, also if JSON
// escapes most of them, and for the numbers of all that a ledger may have.
const MAX_SHARDS_BODY: usize = bytes_usize(512 * KIB);

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ShardsQuery {
    #[serde(default)]
    after: u64,

    #[serde(default)]
    wait_ms: u64,
}

pub(crate) async fn list(State(context): State<Arc<Context>>) -> Json<Vec<BoundLedger>> {
    Json(bindings(&context))
}

// The ledger a sandbox binds as `name`, or the script a script host's
// request acts for, if the binding gives `access`.
pub(crate) async fn ledger(context: &Context, name: &str, access: Access) -> Result<Ledger> {
    let binding = match context.script.get() {
        Some(_) => {
            let operation = GuestOperation::ScriptLedger {
                name: name.to_owned(),
            };
            ask::<Binding>(context, operation).await?
        }
        None => binding(context, name)?.clone(),
    };
    if access == Access::Append && binding.access != Access::Append {
        return Err(Error::denied("the ledger is bound read-only"));
    }

    let instance = &context.attempt.instance;
    Ok(Ledger {
        calls: Arc::new(context.gateway.ledgers.clone()),
        ledger: binding
            .ledger
            .ok_or_else(|| Error::internal("ledger binding was not pinned"))?,
        writer: Writer::Attempt {
            instance: instance.id,
            attempt: instance.attempt,
        },
    })
}

pub(crate) async fn append(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<AppendQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, Unwritten> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    ledger.append(parameters(query)?, &headers, body).await
}

pub(crate) async fn read(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<ReadQuery>,
) -> Result<Response> {
    ledger(&context, &name, Access::Read)
        .await?
        .read(parameters(query)?)
        .await
}

pub(crate) async fn tail(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<ShardQuery>,
) -> Result<Response> {
    ledger(&context, &name, Access::Read)
        .await?
        .tail(parameters(query)?)
        .await
}

// What changed in the list of a ledger's shards after a version.
pub(crate) async fn shards(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<ShardsQuery>,
) -> Result<Json<ShardList>> {
    let query = parameters(query)?;
    let ledger = ledger(&context, &name, Access::Read).await?;
    let limit = Duration::from_millis(query.wait_ms.min(MAX_WAIT_MS));
    let followed = context.gateway.ledgers.followed();
    Ok(Json(
        followed.list(ledger.ledger, query.after, limit).await?,
    ))
}

// Which shards of a ledger the replica should have, once that changes.
pub(crate) async fn assigned_shards(
    State(context): State<Arc<Context>>,
    body: Body,
) -> Result<Json<AssignedShards>> {
    let request: AssignmentRequest =
        json_body(body, MAX_SHARDS_BODY, "invalid request for assigned shards").await?;
    let request = Valid::create(request)?.into_inner();
    let asked_ms = boot_time()?.ms;
    let deadline = deadline(request.wait_ms.unwrap_or(MAX_ASSIGNMENT_WAIT_MS));
    let context = &*context;
    let list = long_poll(
        deadline,
        Duration::ZERO,
        |wait_ms| {
            let operation = GuestOperation::Shards {
                ledger: request.ledger.clone(),
                after: request.after.clone(),
                ready: request.ready.clone(),
                asked_ms,
                wait_ms,
            };
            ask::<AssignedShards>(context, operation)
        },
        |list| request.after.as_ref() != Some(&list.version),
    )
    .await?;
    Ok(Json(list))
}

pub(crate) async fn report_reader(
    State(context): State<Arc<Context>>,
    Path(ledger): Path<Name>,
    body: Body,
) -> Result<StatusCode> {
    let report: ReaderReport =
        json_body(body, MAX_SHARDS_BODY, "invalid positions of a reader").await?;
    let report = Valid::create(report)?.into_inner();
    ask::<()>(&context, GuestOperation::ReportReader { ledger, report }).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn create_shards(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    body: Body,
) -> Result<Json<Vec<ListedShard>>> {
    let ledger = ledger(&context, &name, Access::Append).await?.ledger;
    let request: CreateShardsRequest =
        json_body(body, MAX_SHARDS_BODY, "invalid request for shards").await?;
    let operation = GuestOperation::CreateLedgerShards { ledger, request };
    let shards: Vec<ListedShard> = ask(&context, operation).await?;
    // The caller may use them at once.
    if let Some(version) = shards.iter().map(|shard| shard.version).max() {
        let followed = context.gateway.ledgers.followed();
        followed.reach(ledger, version).await?;
    }
    Ok(Json(shards))
}

pub(crate) async fn claim(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<ClaimQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, Unwritten> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    ledger.claim(parameters(query)?, &headers, body).await
}

pub(crate) async fn release(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<EpochQuery>,
    headers: HeaderMap,
) -> Result<Response, Unwritten> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    ledger.release(parameters(query)?, &headers).await
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Ending {
    #[serde(default)]
    successors: Vec<u32>,
}

// Ends a shard for good, after which its successors take over.
pub(crate) async fn end(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<EndQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, Unwritten> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    let Ending { successors } = json_body(body, MAX_SHARDS_BODY, "invalid end of a shard").await?;
    let distinct: BTreeSet<u32> = successors.iter().copied().collect();
    if successors.len() > MAX_NEW_SHARDS || distinct.len() < successors.len() {
        return Err(Error::invalid(format!(
            "an end names each successor once, at most {MAX_NEW_SHARDS}"
        ))
        .into());
    }
    ledger.end(parameters(query)?, &headers, successors).await
}

pub(crate) async fn trim(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<TrimQuery>,
) -> Result<Response, Unwritten> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    ledger.trim(parameters(query)?).await
}

pub(crate) async fn put_snapshot(
    State(context): State<Arc<Context>>,
    Path((name, index)): Path<(String, u64)>,
    query: Parameters<EpochQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, Unwritten> {
    let query = parameters(query)?;
    let ledger = ledger(&context, &name, Access::Append).await?;
    let (body, objects) = snapshot_objects(&headers, body).await?;
    let kept = objects.is_some();
    if let Some(objects) = objects {
        let operation = GuestOperation::KeepSnapshotObjects {
            ledger: ledger.ledger,
            shard: query.shard,
            index,
            objects,
        };
        ask::<()>(&context, operation).await?;
    }

    ledger
        .put_snapshot(index, query, kept, &headers, body)
        .await
}

pub(crate) async fn snapshots(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<ShardQuery>,
) -> Result<Response> {
    ledger(&context, &name, Access::Read)
        .await?
        .snapshots(parameters(query)?)
        .await
}

pub(crate) async fn get_snapshot(
    State(context): State<Arc<Context>>,
    Path((name, index)): Path<(String, String)>,
    query: Parameters<ShardQuery>,
) -> Result<Response> {
    let index = snapshot_index(&index)?;
    ledger(&context, &name, Access::Read)
        .await?
        .get_snapshot(parameters(query)?, index)
        .await
}

pub(crate) fn bindings(context: &Context) -> Vec<BoundLedger> {
    context
        .attempt
        .instance
        .spec
        .ledgers
        .iter()
        .map(|binding| BoundLedger {
            name: binding.name.as_str().to_owned(),
            access: binding.access,
            reader: binding.reader.as_ref().map(ToString::to_string),
            assign: binding.assign,
        })
        .collect()
}

fn binding<'a>(context: &'a Context, name: &str) -> Result<&'a Binding> {
    context
        .attempt
        .instance
        .spec
        .ledgers
        .iter()
        .find(|binding| binding.name == name)
        .ok_or_else(|| Error::not_found("this sandbox binds no such ledger"))
}
