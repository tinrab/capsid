//! The guest socket's routes: identity, ledgers, children, and brokers.

use super::{
    ATTACH_INTERVAL, ChildOperation, Context, GuestOperation, GuestReply, LEASE_HEADER,
    MAX_COMMAND_BYTES, MAX_DECISION_WAIT, MAX_DEFINITION_BYTES, authority, not_found,
};
use crate::{
    domain::{AttemptId, RequestId},
    ledger::{
        AppendRequest, Binding, LeaseRequest, LeaseToken, LedgerOperation, LedgerReply,
        MAX_ENTRY_BYTES, MAX_READ_ENTRIES, MAX_READ_WAIT, MAX_SNAPSHOT_BYTES, Query,
        SnapshotRequest,
    },
    workload::Spec,
};
use axum::http::{Method, Request};
use cell_protocol::guest::{REQUEST_HEADER, VERSION};
use http_body_util::{BodyExt, Limited};
use hyper::body::Incoming;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, io, time::Duration};
use tokio::time::Instant;

pub(super) async fn route(context: &Context, request: Request<Incoming>) -> io::Result<Value> {
    let Some(path) = request
        .uri()
        .path()
        .strip_prefix(VERSION)
        .map(str::to_owned)
    else {
        return Err(not_found());
    };
    let query: BTreeMap<String, String> = request
        .uri()
        .query()
        .map(|query| {
            url::form_urlencoded::parse(query.as_bytes())
                .into_owned()
                .collect()
        })
        .unwrap_or_default();
    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
    match (request.method().clone(), segments.as_slice()) {
        (Method::GET, ["self"]) => Ok(identity(context)),
        (Method::GET, ["brokers"]) => value(authority(context, GuestOperation::Brokers).await?),
        (Method::GET, ["ledgers"]) => Ok(json!(bindings(context))),
        (method, ["ledgers", name, action]) => {
            ledger(context, request, method, name, action, &query).await
        }
        (Method::GET, ["children"]) => child(context, ChildOperation::List).await,
        (Method::POST, ["children"]) => {
            let request_id = request_id(&request)?;
            let spec: Spec =
                serde_json::from_value(json_body(request, MAX_DEFINITION_BYTES).await?)
                    .map_err(|error| invalid(&format!("invalid child definition: {error}")))?;
            child(
                context,
                ChildOperation::Spawn {
                    request: request_id,
                    spec: Box::new(spec),
                },
            )
            .await
        }
        (Method::GET, ["children", name]) => {
            let deadline = Instant::now() + wait(&query, Duration::ZERO)?;
            loop {
                let value = child(
                    context,
                    ChildOperation::Inspect {
                        name: (*name).to_owned(),
                    },
                )
                .await?;
                if finished(&value) || Instant::now() >= deadline {
                    return Ok(value);
                }
                tokio::time::sleep(ATTACH_INTERVAL).await;
            }
        }
        (Method::GET, ["children", name, "logs"]) => {
            let operation = ChildOperation::Logs {
                name: (*name).to_owned(),
                replica: replica(&query)?,
                attempt: attempt(&query)?,
                serial: query.get("serial").is_some_and(|value| value == "true"),
                offset: number(&query, "offset")?.unwrap_or(0),
            };
            // Follow: wait for output past `offset`, polling the child's VM gently.
            let deadline = Instant::now() + wait(&query, Duration::ZERO)?;
            loop {
                let value = child(context, operation.clone()).await?;
                if value["text"] != "" || Instant::now() >= deadline {
                    return Ok(value);
                }
                tokio::time::sleep(ATTACH_INTERVAL).await;
            }
        }
        (Method::POST, ["children", name, "exec"]) => {
            let request_id = request_id(&request)?;
            let command: Command =
                serde_json::from_value(json_body(request, MAX_COMMAND_BYTES).await?)
                    .map_err(|error| invalid(&format!("invalid command: {error}")))?;
            if command.argv.is_empty() {
                return Err(invalid("command needs at least an executable"));
            }
            let deadline = Instant::now() + wait(&query, MAX_READ_WAIT)?;
            let started = child(
                context,
                ChildOperation::Exec {
                    name: (*name).to_owned(),
                    replica: command.replica,
                    attempt: None,
                    request: request_id,
                    argv: Some(command.argv),
                },
            )
            .await?;
            command_result(
                context,
                name,
                command.replica,
                request_id,
                started,
                deadline,
            )
            .await
        }
        (Method::GET, ["children", name, "exec", request]) => {
            let request_id = request
                .parse::<RequestId>()
                .map_err(|_| invalid("command id must be a request id"))?;
            let replica = replica(&query)?;
            let deadline = Instant::now() + wait(&query, Duration::ZERO)?;
            let status = child(
                context,
                ChildOperation::Exec {
                    name: (*name).to_owned(),
                    replica,
                    attempt: attempt(&query)?,
                    request: request_id,
                    argv: None,
                },
            )
            .await?;
            command_result(context, name, replica, request_id, status, deadline).await
        }
        (Method::DELETE, ["children", name]) => {
            let request_id = request_id(&request)?;
            child(
                context,
                ChildOperation::Remove {
                    request: request_id,
                    name: (*name).to_owned(),
                },
            )
            .await
        }
        _ => Err(not_found()),
    }
}

/// A command for a child, from the request body.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    argv: Vec<String>,
    #[serde(default)]
    replica: u16,
}

/// Poll a child command until it exits or `deadline` passes. The reply names
/// the command and the attempt it runs in, so a caller can query it later.
async fn command_result(
    context: &Context,
    name: &str,
    replica: u16,
    request: RequestId,
    mut value: Value,
    deadline: Instant,
) -> io::Result<Value> {
    let attempt: AttemptId = serde_json::from_value(value["attempt"].clone())
        .map_err(|_| io::Error::other("child command reply has no attempt"))?;
    while value["state"] == "running" && Instant::now() < deadline {
        tokio::time::sleep(ATTACH_INTERVAL).await;
        value = child(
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
    Ok(value)
}

fn replica(query: &BTreeMap<String, String>) -> io::Result<u16> {
    number(query, "replica")?
        .map(u16::try_from)
        .transpose()
        .map_err(|_| invalid("replica must be a replica ordinal"))
        .map(Option::unwrap_or_default)
}

fn attempt(query: &BTreeMap<String, String>) -> io::Result<Option<AttemptId>> {
    query
        .get("attempt")
        .map(|value| value.parse::<AttemptId>())
        .transpose()
        .map_err(|_| invalid("attempt must be an attempt id"))
}

/// The `wait_millis` query, bounded by `MAX_READ_WAIT`.
fn wait(query: &BTreeMap<String, String>, default: Duration) -> io::Result<Duration> {
    Ok(number(query, "wait_millis")?
        .map_or(default, Duration::from_millis)
        .min(MAX_READ_WAIT))
}

fn bindings(context: &Context) -> Vec<Value> {
    context
        .instance
        .spec
        .ledgers
        .iter()
        .map(|binding| json!({"name": binding.name, "access": binding.access}))
        .collect()
}

/// The sandbox's identity, from its host's record of the instance.
fn identity(context: &Context) -> Value {
    let instance = &context.instance;
    let environment = &instance.spec.env;
    json!({
        "instance": instance.id,
        "attempt": instance.attempt,
        "name": instance.spec.name,
        "workload": environment.get("CELL_WORKLOAD"),
        "replica": environment.get("CELL_REPLICA"),
        "ordinal": environment
            .get("CELL_REPLICA_ORDINAL")
            .and_then(|ordinal| ordinal.parse::<u16>().ok()),
        "node": instance.worker,
        "resources": instance.spec.resources,
        "egress": instance.spec.egress,
        "ledgers": bindings(context),
        "children": instance.spec.children,
    })
}

/// Whether a child job has a final result.
fn finished(child: &Value) -> bool {
    child["job"]["state"]["kind"] == "finished"
}

async fn child(context: &Context, operation: ChildOperation) -> io::Result<Value> {
    value(authority(context, GuestOperation::Child(operation)).await?)
}

fn value(reply: GuestReply) -> io::Result<Value> {
    match reply {
        GuestReply::Value(value) => Ok(value),
        _ => Err(io::Error::other(
            "guest authority returned an unexpected reply",
        )),
    }
}

async fn ledger(
    context: &Context,
    request: Request<Incoming>,
    method: Method,
    name: &str,
    action: &str,
    query: &BTreeMap<String, String>,
) -> io::Result<Value> {
    let binding = binding(context, name)?;
    match (method, action) {
        (Method::POST, "entries") => {
            let request_id = request_id(&request)?;
            let lease = lease(&request)?;
            let expected_next = number(query, "expect_next")?;
            let data = json_body(request, MAX_ENTRY_BYTES).await?;
            let append = AppendRequest {
                request_id,
                data,
                expected_next,
                lease,
            };
            append.encoded()?;
            ledger_call(context, binding, LedgerOperation::Append(append))
                .await
                .map(reply)
        }
        (Method::POST, "snapshot") => {
            let request_id = request_id(&request)?;
            let lease = lease(&request)?;
            let index =
                number(query, "index")?.ok_or_else(|| invalid("snapshot requires ?index=N"))?;
            let data = json_body(request, MAX_SNAPSHOT_BYTES).await?;
            let snapshot = SnapshotRequest {
                request_id,
                index,
                data,
                lease,
            };
            snapshot.encoded()?;
            ledger_call(context, binding, LedgerOperation::Snapshot(snapshot))
                .await
                .map(reply)
        }
        (Method::POST, "lease") => {
            let operation = LeaseRequest {
                ttl_millis: number(query, "ttl_millis")?.unwrap_or(30_000),
                release: query.get("release").is_some_and(|value| value == "true"),
            };
            ledger_call(context, binding, LedgerOperation::Lease(operation))
                .await
                .map(reply)
        }
        (Method::GET, "entries") => {
            let query_value = Query {
                from: number(query, "from")?.unwrap_or(1),
                limit: number(query, "limit")?.map_or(MAX_READ_ENTRIES, |limit| limit as usize),
            };
            // Each decision waits for an append where the ledger lives, so an
            // idle reader costs one call per `MAX_DECISION_WAIT`, not a poll.
            let deadline = Instant::now() + wait(query, Duration::ZERO)?;
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let read = LedgerOperation::Read {
                    query: query_value,
                    wait_millis: remaining.min(MAX_DECISION_WAIT).as_millis() as u64,
                };
                let reply = ledger_call(context, binding, read).await?;
                let LedgerReply::Page(page) = reply else {
                    return Err(io::Error::other("ledger authority returned an append"));
                };
                if !page.entries.is_empty() || page.snapshot.is_some() || Instant::now() >= deadline
                {
                    return Ok(json!(page));
                }
            }
        }
        _ => Err(not_found()),
    }
}

fn reply(reply: LedgerReply) -> Value {
    match reply {
        LedgerReply::Appended(appended) => json!({"index": appended.index}),
        LedgerReply::Page(page) => json!(page),
        LedgerReply::Snapshot(snapshot) => json!({"index": snapshot.index}),
        LedgerReply::Lease(lease) => json!(lease),
    }
}

fn request_id(request: &Request<Incoming>) -> io::Result<RequestId> {
    match request.headers().get(REQUEST_HEADER) {
        Some(value) => value
            .to_str()
            .ok()
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| invalid("x-cell-request-id must be a UUID")),
        None => Ok(RequestId::new()),
    }
}

fn lease(request: &Request<Incoming>) -> io::Result<Option<LeaseToken>> {
    request
        .headers()
        .get(LEASE_HEADER)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse().ok())
                .map(LeaseToken)
                .ok_or_else(|| invalid("x-cell-lease must be a lease token"))
        })
        .transpose()
}

async fn json_body(request: Request<Incoming>, limit: usize) -> io::Result<Value> {
    let body = Limited::new(request.into_body(), limit)
        .collect()
        .await
        .map_err(|_| invalid("request body exceeds its size limit"))?
        .to_bytes();
    serde_json::from_slice(&body).map_err(|error| invalid(&format!("body is not JSON: {error}")))
}

fn binding<'a>(context: &'a Context, name: &str) -> io::Result<&'a Binding> {
    context
        .instance
        .spec
        .ledgers
        .iter()
        .find(|binding| binding.name == name)
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "this sandbox binds no such ledger"))
}

fn number(query: &BTreeMap<String, String>, key: &str) -> io::Result<Option<u64>> {
    query
        .get(key)
        .map(|value| {
            value
                .parse()
                .map_err(|_| invalid(&format!("{key} must be a non-negative integer")))
        })
        .transpose()
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.to_owned())
}

async fn ledger_call(
    context: &Context,
    binding: &Binding,
    operation: LedgerOperation,
) -> io::Result<LedgerReply> {
    let ledger = binding
        .ledger
        .ok_or_else(|| io::Error::other("ledger binding was not pinned"))?;
    match authority(context, GuestOperation::Ledger { ledger, operation }).await? {
        GuestReply::Ledger(reply) => Ok(reply),
        _ => Err(io::Error::other(
            "ledger authority returned an unexpected reply",
        )),
    }
}
