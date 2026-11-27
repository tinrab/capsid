use std::{collections::BTreeMap, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, State},
    http::HeaderMap,
    routing::{get, post},
};
use cell_model::{
    AttemptId, ChildBudget, EgressPolicy, InstanceId, NodeId, RequestId, Resources,
    ledger::{Access, Binding},
    workload::Spec,
};
use cell_protocol::{
    ErrorReport,
    guest::{REQUEST_HEADER, VERSION},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::Instant;

use super::{
    ATTACH_INTERVAL, ChildOperation, Context, GuestOperation, GuestReply, LEASE_HEADER,
    MAX_COMMAND_BYTES, MAX_DECISION_WAIT, MAX_DEFINITION_BYTES, UNKNOWN_ENDPOINT, authority,
};
use crate::{
    error::{Error, Result},
    ledger::{
        AppendRequest, LeaseRequest, LeaseToken, LedgerOperation, LedgerReply, MAX_ENTRY_BYTES,
        MAX_READ_ENTRIES, MAX_READ_WAIT, MAX_SNAPSHOT_BYTES, Query as LedgerQuery, SnapshotRequest,
    },
    logs::LogStream,
};

const DEFAULT_LEASE_TTL_MS: u64 = 30_000;

type Parameters = Query<BTreeMap<String, String>>;

type Reply<T = Value> = Result<Json<T>, Error>;

pub(crate) fn router(context: Arc<Context>) -> Router {
    let routes = Router::new()
        .route("/self", get(identity))
        .route("/brokers", get(brokers))
        .route("/ledgers", get(ledgers))
        .route("/ledgers/{name}/entries", post(append).get(read))
        .route("/ledgers/{name}/snapshot", post(snapshot))
        .route("/ledgers/{name}/lease", post(lease))
        .route("/children", get(list_children).post(spawn_child))
        .route("/children/{name}", get(inspect_child).delete(remove_child))
        .route("/children/{name}/logs", get(child_logs))
        .route("/children/{name}/exec", post(exec))
        .route("/children/{name}/exec/{request}", get(exec_status));
    Router::new()
        .nest(VERSION, routes)
        .fallback(unknown)
        .method_not_allowed_fallback(unknown)
        .with_state(context)
}

async fn unknown() -> Error {
    Error::not_found(UNKNOWN_ENDPOINT)
}

#[derive(Serialize)]
struct LedgerBinding<'a> {
    name: &'a str,
    access: &'a Access,
}

#[derive(Serialize)]
struct Identity<'a> {
    instance: InstanceId,
    attempt: AttemptId,
    name: &'a str,
    workload: Option<&'a String>,
    replica: Option<&'a String>,
    ordinal: Option<u16>,
    node: Option<NodeId>,
    resources: &'a Resources,
    egress: &'a EgressPolicy,
    ledgers: Vec<LedgerBinding<'a>>,
    children: Option<&'a ChildBudget>,
}

async fn identity(State(context): State<Arc<Context>>) -> Json<Value> {
    let instance = &context.instance;
    let environment = &instance.spec.environment;
    let identity = Identity {
        instance: instance.id,
        attempt: instance.attempt,
        name: instance.spec.name.as_str(),
        workload: environment.get("CELL_WORKLOAD"),
        replica: environment.get("CELL_REPLICA"),
        ordinal: environment
            .get("CELL_REPLICA_ORDINAL")
            .and_then(|ordinal| ordinal.parse::<u16>().ok()),
        node: instance.worker,
        resources: &instance.spec.resources,
        egress: &instance.spec.egress,
        ledgers: bindings(&context),
        children: instance.spec.children.as_ref(),
    };
    Json(json!(identity))
}

async fn brokers(State(context): State<Arc<Context>>) -> Reply {
    value(authority(&context, GuestOperation::Brokers).await?)
}

async fn ledgers(State(context): State<Arc<Context>>) -> Json<Value> {
    Json(json!(bindings(&context)))
}

async fn list_children(State(context): State<Arc<Context>>) -> Reply {
    child(&context, ChildOperation::List).await
}

async fn spawn_child(State(context): State<Arc<Context>>, headers: HeaderMap, body: Body) -> Reply {
    let request = request_id(&headers)?;
    let spec: Spec = serde_json::from_value(json_body(body, MAX_DEFINITION_BYTES).await?)
        .map_err(|error| Error::invalid(format!("invalid child definition: {}", error.report())))?;
    child(
        &context,
        ChildOperation::Spawn {
            request,
            spec: Box::new(spec),
        },
    )
    .await
}

async fn inspect_child(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    Query(query): Parameters,
) -> Reply {
    let deadline = Instant::now() + wait(&query, Duration::ZERO)?;
    loop {
        let Json(value) = child(&context, ChildOperation::Inspect { name: name.clone() }).await?;
        if finished(&value) || Instant::now() >= deadline {
            return Ok(Json(value));
        }

        tokio::time::sleep(ATTACH_INTERVAL).await;
    }
}

async fn remove_child(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Reply {
    let request = request_id(&headers)?;
    child(&context, ChildOperation::Remove { request, name }).await
}

async fn child_logs(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    Query(query): Parameters,
) -> Reply {
    let operation = ChildOperation::Logs {
        name,
        replica: replica(&query)?,
        attempt: attempt(&query)?,
        stream: LogStream::selected(query.get("serial").is_some_and(|value| value == "true")),
        offset: number(&query, "offset")?.unwrap_or(0),
    };
    // Follow: wait for output past `offset`, polling the child's VM gently.
    let deadline = Instant::now() + wait(&query, Duration::ZERO)?;
    loop {
        let Json(value) = child(&context, operation.clone()).await?;
        if value["text"] != "" || Instant::now() >= deadline {
            return Ok(Json(value));
        }

        tokio::time::sleep(ATTACH_INTERVAL).await;
    }
}

async fn exec(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    Query(query): Parameters,
    headers: HeaderMap,
    body: Body,
) -> Reply {
    let request = request_id(&headers)?;
    let command: Command = serde_json::from_value(json_body(body, MAX_COMMAND_BYTES).await?)
        .map_err(|error| Error::invalid(format!("invalid command: {}", error.report())))?;
    if command.argv.is_empty() {
        return Err(Error::invalid("command needs at least an executable"));
    }

    let deadline = Instant::now() + wait(&query, MAX_READ_WAIT)?;
    let Json(started) = child(
        &context,
        ChildOperation::Exec {
            name: name.clone(),
            replica: command.replica,
            attempt: None,
            request,
            argv: Some(command.argv),
        },
    )
    .await?;
    command_result(&context, &name, command.replica, request, started, deadline).await
}

async fn exec_status(
    State(context): State<Arc<Context>>,
    Path((name, request)): Path<(String, String)>,
    Query(query): Parameters,
) -> Reply {
    let request = request
        .parse::<RequestId>()
        .map_err(|_| Error::invalid("command id must be a request id"))?;
    let replica = replica(&query)?;
    let deadline = Instant::now() + wait(&query, Duration::ZERO)?;
    let Json(status) = child(
        &context,
        ChildOperation::Exec {
            name: name.clone(),
            replica,
            attempt: attempt(&query)?,
            request,
            argv: None,
        },
    )
    .await?;
    command_result(&context, &name, replica, request, status, deadline).await
}

async fn append(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    Query(query): Parameters,
    headers: HeaderMap,
    body: Body,
) -> Reply {
    let binding = binding(&context, &name)?;
    let append = AppendRequest {
        request_id: request_id(&headers)?,
        lease: lease_token(&headers)?,
        expected_next: number(&query, "expect_next")?,
        data: json_body(body, MAX_ENTRY_BYTES).await?,
    };
    append.encoded()?;
    ledger_call(&context, binding, LedgerOperation::Append(append)).await
}

async fn snapshot(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    Query(query): Parameters,
    headers: HeaderMap,
    body: Body,
) -> Reply {
    let binding = binding(&context, &name)?;
    let snapshot = SnapshotRequest {
        request_id: request_id(&headers)?,
        lease: lease_token(&headers)?,
        index: number(&query, "index")?
            .ok_or_else(|| Error::invalid("snapshot requires ?index=N"))?,
        data: json_body(body, MAX_SNAPSHOT_BYTES).await?,
    };
    snapshot.encoded()?;
    ledger_call(&context, binding, LedgerOperation::Snapshot(snapshot)).await
}

async fn lease(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    Query(query): Parameters,
) -> Reply {
    let binding = binding(&context, &name)?;
    let operation = LeaseRequest {
        ttl_ms: number(&query, "ttl_ms")?.unwrap_or(DEFAULT_LEASE_TTL_MS),
        release: query.get("release").is_some_and(|value| value == "true"),
    };
    ledger_call(&context, binding, LedgerOperation::Lease(operation)).await
}

async fn read(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    Query(query): Parameters,
) -> Reply {
    let binding = binding(&context, &name)?;
    let range = LedgerQuery {
        from: number(&query, "from")?.unwrap_or(1),
        limit: number(&query, "limit")?.map_or(MAX_READ_ENTRIES, |limit| limit as usize),
    };
    // Each decision waits for an append where the ledger lives, so an
    // idle reader costs one call per `MAX_DECISION_WAIT`, not a poll.
    let deadline = Instant::now() + wait(&query, Duration::ZERO)?;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let read = LedgerOperation::Read {
            query: range,
            wait_ms: remaining.min(MAX_DECISION_WAIT).as_millis() as u64,
        };
        let LedgerReply::Page(page) = ledger_reply(&context, binding, read).await? else {
            return Err(Error::internal("ledger authority returned an append"));
        };
        if !page.entries.is_empty() || page.snapshot.is_some() || Instant::now() >= deadline {
            return Ok(Json(json!(page)));
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    argv: Vec<String>,
    #[serde(default)]
    replica: u16,
}

async fn command_result(
    context: &Context,
    name: &str,
    replica: u16,
    request: RequestId,
    mut value: Value,
    deadline: Instant,
) -> Reply {
    let attempt: AttemptId = serde_json::from_value(value["attempt"].clone())
        .map_err(|_| Error::internal("child command reply has no attempt"))?;
    while value["state"] == "running" && Instant::now() < deadline {
        tokio::time::sleep(ATTACH_INTERVAL).await;
        Json(value) = child(
            context,
            ChildOperation::Exec {
                name: name.to_owned(),
                replica,
                attempt: Some(attempt),
                request,
                argv: None,
            },
        )
        .await?;
    }

    value["request"] = json!(request);
    Ok(Json(value))
}

fn replica(query: &BTreeMap<String, String>) -> Result<u16> {
    number(query, "replica")?
        .map(u16::try_from)
        .transpose()
        .map_err(|_| Error::invalid("replica must be a replica ordinal"))
        .map(Option::unwrap_or_default)
}

fn attempt(query: &BTreeMap<String, String>) -> Result<Option<AttemptId>> {
    query
        .get("attempt")
        .map(|value| value.parse::<AttemptId>())
        .transpose()
        .map_err(|_| Error::invalid("attempt must be an attempt id"))
}

fn wait(query: &BTreeMap<String, String>, default: Duration) -> Result<Duration> {
    Ok(number(query, "wait_ms")?
        .map_or(default, Duration::from_millis)
        .min(MAX_READ_WAIT))
}

fn bindings(context: &Context) -> Vec<LedgerBinding<'_>> {
    context
        .instance
        .spec
        .ledgers
        .iter()
        .map(|binding| LedgerBinding {
            name: binding.name.as_str(),
            access: &binding.access,
        })
        .collect()
}

fn finished(child: &Value) -> bool {
    child["job"]["state"]["kind"] == "finished"
}

async fn child(context: &Context, operation: ChildOperation) -> Reply {
    value(authority(context, GuestOperation::Child(operation)).await?)
}

fn value(reply: GuestReply) -> Reply {
    match reply {
        GuestReply::Value(value) => Ok(Json(value)),
        _ => Err(Error::internal(
            "guest authority returned an unexpected reply",
        )),
    }
}

#[derive(Serialize)]
struct Index {
    index: u64,
}

fn reply(reply: LedgerReply) -> Value {
    match reply {
        LedgerReply::Appended(appended) => json!(Index {
            index: appended.index
        }),
        LedgerReply::Page(page) => json!(page),
        LedgerReply::Snapshot(snapshot) => json!(Index {
            index: snapshot.index
        }),
        LedgerReply::Lease(lease) => json!(lease),
    }
}

fn request_id(headers: &HeaderMap) -> Result<RequestId> {
    match headers.get(REQUEST_HEADER) {
        Some(value) => value
            .to_str()
            .ok()
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| Error::invalid("x-cell-request-id must be a UUID")),
        None => Ok(RequestId::new()),
    }
}

fn lease_token(headers: &HeaderMap) -> Result<Option<LeaseToken>> {
    headers
        .get(LEASE_HEADER)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse().ok())
                .map(LeaseToken)
                .ok_or_else(|| Error::invalid("x-cell-lease must be a lease token"))
        })
        .transpose()
}

async fn json_body(body: Body, limit: usize) -> Result<Value> {
    let body = axum::body::to_bytes(body, limit)
        .await
        .map_err(|_| Error::invalid("request body exceeds its size limit"))?;
    serde_json::from_slice(&body)
        .map_err(|error| Error::invalid(format!("body is not JSON: {}", error.report())))
}

fn binding<'a>(context: &'a Context, name: &str) -> Result<&'a Binding> {
    context
        .instance
        .spec
        .ledgers
        .iter()
        .find(|binding| binding.name == name)
        .ok_or_else(|| Error::not_found("this sandbox binds no such ledger"))
}

fn number(query: &BTreeMap<String, String>, key: &str) -> Result<Option<u64>> {
    query
        .get(key)
        .map(|value| {
            value
                .parse()
                .map_err(|_| Error::invalid(format!("{key} must be a non-negative integer")))
        })
        .transpose()
}

async fn ledger_call(context: &Context, binding: &Binding, operation: LedgerOperation) -> Reply {
    Ok(Json(reply(
        ledger_reply(context, binding, operation).await?,
    )))
}

async fn ledger_reply(
    context: &Context,
    binding: &Binding,
    operation: LedgerOperation,
) -> Result<LedgerReply> {
    let ledger = binding
        .ledger
        .ok_or_else(|| Error::internal("ledger binding was not pinned"))?;
    match authority(context, GuestOperation::Ledger { ledger, operation }).await? {
        GuestReply::Ledger(reply) => Ok(reply),
        _ => Err(Error::internal(
            "ledger authority returned an unexpected reply",
        )),
    }
}
