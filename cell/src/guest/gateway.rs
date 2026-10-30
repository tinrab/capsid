//! Host side of the guest's local Cell socket.
//!
//! Each running attempt gets a listener on its VMM's vsock port. The
//! connecting process must be that VMM, so the sandbox and attempt come from
//! supervisor state and never from the request.

use std::{
    collections::BTreeMap,
    convert::Infallible,
    fs, io,
    os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _, chown},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use axum::http::{HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    net::{UnixListener, UnixStream},
    sync::{Semaphore, watch},
    task::{JoinHandle, JoinSet},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use cell_protocol::guest::{PORT, REQUEST_HEADER, VERSION};

use super::{ChildOperation, GuestCall, GuestOperation, GuestReply, MAX_DECISION_WAIT};
use crate::{
    client::Client,
    cluster::sessions::Session,
    domain::{AttemptId, DesiredState, Instance, NodeId, ProcessIdentity, RequestId},
    error::{BoundaryError, Category},
    ledger::{
        AppendRequest, Binding, LeaseRequest, LeaseToken, LedgerOperation, LedgerReply,
        MAX_ENTRY_BYTES, MAX_READ_ENTRIES, MAX_SNAPSHOT_BYTES, Query, SnapshotRequest,
    },
    supervisor::RuntimeMode,
    workload::Spec,
};

/// Largest child definition a guest may send.
const MAX_DEFINITION_BYTES: usize = 64 * 1024;
/// Header carrying the lease token while a lease is held.
pub const LEASE_HEADER: &str = "x-cell-lease";
/// Longest a guest read waits for new entries.
const MAX_WAIT: Duration = Duration::from_secs(30);
/// How often a wait for a child's state or output polls for it.
const ATTACH_INTERVAL: Duration = Duration::from_millis(500);
const MAX_COMMAND_BYTES: usize = 64 * 1024;
const AUTHORITY_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a new connection may take to send its request headers.
const HEADER_TIMEOUT: Duration = Duration::from_secs(10);
/// Simultaneous guest connections across all attempts on this host.
const GLOBAL_CONNECTIONS: usize = 256;
const MAX_LISTENERS: usize = 256;

/// Running attempts on this node, refreshed by the worker's reconcile loop.
#[derive(Clone)]
pub(crate) struct Handle(watch::Sender<Vec<Instance>>);

impl Handle {
    pub(crate) fn update(&self, instances: &[Instance], node: NodeId) {
        let selected = instances
            .iter()
            .filter(|instance| {
                instance.desired == DesiredState::Running
                    && instance.worker.is_none_or(|owner| owner == node)
            })
            .cloned()
            .collect();
        self.0.send_replace(selected);
    }
}

/// Where guest calls are decided.
#[derive(Clone)]
pub(crate) enum Endpoint {
    /// The controller in this process, through its local API socket.
    Local(PathBuf),
    /// The cluster controller, through this worker's session.
    Worker,
}

pub(crate) struct Service {
    handle: Handle,
    session: watch::Sender<Option<Session>>,
    stop: CancellationToken,
    task: JoinHandle<()>,
}

struct Listener {
    stop: CancellationToken,
    task: JoinHandle<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}

#[derive(Clone)]
struct Context {
    root: PathBuf,
    endpoint: Endpoint,
    session: watch::Receiver<Option<Session>>,
    instance: Instance,
    process: ProcessIdentity,
    uid: u32,
}

impl Service {
    pub(crate) fn start(root: PathBuf, mode: RuntimeMode, endpoint: Endpoint) -> Self {
        let (instances, mut updates) = watch::channel(Vec::<Instance>::new());
        let (session, current) = watch::channel(None);
        let stop = CancellationToken::new();
        let stopping = stop.clone();
        let task = tokio::spawn(async move {
            let mut listeners = BTreeMap::<AttemptId, Listener>::new();
            let permits = Arc::new(Semaphore::new(GLOBAL_CONNECTIONS));
            loop {
                tokio::select! {
                    _ = stopping.cancelled() => break,
                    result = updates.changed() => if result.is_err() { break },
                }
                let selected = updates.borrow_and_update().clone();
                listeners.retain(|attempt, _| {
                    selected.iter().any(|instance| instance.attempt == *attempt)
                });
                for instance in selected {
                    if listeners.contains_key(&instance.attempt) || listeners.len() >= MAX_LISTENERS
                    {
                        continue;
                    }
                    let directory = root.clone();
                    let value = instance.clone();
                    let located = tokio::task::spawn_blocking(move || {
                        crate::workspace::storage::execution_endpoint(&directory, &value)
                    })
                    .await;
                    // The VM may not be live yet; the next reconcile retries.
                    let Ok(Ok((socket, process))) = located else {
                        continue;
                    };
                    let path = socket.with_file_name(format!("vsock.sock_{PORT}"));
                    let uid = if mode == RuntimeMode::Jailed {
                        65534
                    } else {
                        rustix::process::geteuid().as_raw()
                    };
                    let listener = match bind(&path, uid) {
                        Ok(listener) => listener,
                        Err(error) => {
                            eprintln!("guest gateway {}: {error}", instance.attempt);
                            continue;
                        }
                    };
                    let token = stopping.child_token();
                    let attempt = instance.attempt;
                    let context = Arc::new(Context {
                        root: root.clone(),
                        endpoint: endpoint.clone(),
                        session: current.clone(),
                        instance,
                        process,
                        uid,
                    });
                    let task = tokio::spawn(accept(
                        listener,
                        path,
                        context,
                        Arc::clone(&permits),
                        token.clone(),
                    ));
                    listeners.insert(attempt, Listener { stop: token, task });
                }
            }
        });
        Self {
            handle: Handle(instances),
            session,
            stop,
            task,
        }
    }

    pub(crate) fn handle(&self) -> Handle {
        self.handle.clone()
    }

    pub(crate) fn update(&self, session: Option<Session>) {
        self.session.send_replace(session);
    }

    pub(crate) async fn shutdown(mut self) {
        self.stop.cancel();
        let _ = (&mut self.task).await;
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}

fn bind(path: &Path, uid: u32) -> io::Result<UnixListener> {
    if path.try_exists()? {
        let metadata = fs::symlink_metadata(path)?;
        if !metadata.file_type().is_socket() || metadata.uid() != uid {
            return Err(io::Error::other(
                "guest gateway path is not an owned socket",
            ));
        }
        fs::remove_file(path)?;
    }
    let listener = UnixListener::bind(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    if uid != rustix::process::geteuid().as_raw() {
        chown(path, Some(uid), Some(uid))?;
    }
    Ok(listener)
}

async fn accept(
    listener: UnixListener,
    path: PathBuf,
    context: Arc<Context>,
    permits: Arc<Semaphore>,
    stop: CancellationToken,
) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            result = listener.accept() => {
                let Ok((stream, _)) = result else { break };
                let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
                    eprintln!("guest gateway: connection limit reached");
                    continue;
                };
                let context = Arc::clone(&context);
                connections.spawn(async move {
                    let _permit = permit;
                    if let Err(error) = serve(context, stream).await {
                        eprintln!("guest gateway: {error}");
                    }
                });
            }
            _ = connections.join_next(), if !connections.is_empty() => {}
        }
    }
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    let _ = fs::remove_file(path);
}

async fn serve(context: Arc<Context>, stream: UnixStream) -> io::Result<()> {
    let peer = stream.peer_cred()?;
    if peer.uid() != context.uid
        || peer.pid().and_then(|pid| u32::try_from(pid).ok()) != Some(context.process.pid)
        || !crate::host::process_is_live(&context.process)?
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "guest connection is not the owned VMM",
        ));
    }
    // One request per connection. A guest's close does not reach this side
    // through the VMM's vsock, so a kept-alive connection would never end and
    // would hold its guest and host connection slots forever.
    http1::Builder::new()
        .keep_alive(false)
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT)
        .max_buf_size(MAX_ENTRY_BYTES + 16 * 1024)
        .serve_connection(
            TokioIo::new(stream),
            service_fn(move |request| {
                let context = Arc::clone(&context);
                async move { Ok::<_, Infallible>(respond(route(&context, request).await)) }
            }),
        )
        .await
        .map_err(io::Error::other)
}

fn respond(result: io::Result<Value>) -> Response<Full<Bytes>> {
    let (status, body) = match result {
        Ok(value) => (StatusCode::OK, value),
        Err(error) => {
            let category = Category::from_io(&error);
            let status = StatusCode::from_u16(category.status())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let body = serde_json::to_value(BoundaryError::new(category, error.to_string()))
                .unwrap_or(Value::Null);
            (status, body)
        }
    };
    let mut response = Response::new(Full::new(Bytes::from(body.to_string())));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert("content-type", HeaderValue::from_static("application/json"));
    response
}

fn not_found() -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, "unknown local Cell endpoint")
}

async fn route(context: &Context, request: Request<Incoming>) -> io::Result<Value> {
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
            let deadline = Instant::now() + wait(&query, MAX_WAIT)?;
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

/// The `wait_millis` query, bounded by `MAX_WAIT`.
fn wait(query: &BTreeMap<String, String>, default: Duration) -> io::Result<Duration> {
    Ok(number(query, "wait_millis")?
        .map_or(default, Duration::from_millis)
        .min(MAX_WAIT))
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
                let reply = ledger_waiting(
                    context,
                    binding,
                    LedgerOperation::Read(query_value),
                    remaining,
                )
                .await?;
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
    ledger_waiting(context, binding, operation, Duration::ZERO).await
}

/// Perform a ledger operation; a read that finds no entries may wait up to
/// `wait` where controller state lives, for an append.
async fn ledger_waiting(
    context: &Context,
    binding: &Binding,
    operation: LedgerOperation,
    wait: Duration,
) -> io::Result<LedgerReply> {
    let ledger = binding
        .ledger
        .ok_or_else(|| io::Error::other("ledger binding was not pinned"))?;
    match authority_waiting(context, GuestOperation::Ledger { ledger, operation }, wait).await? {
        GuestReply::Ledger(reply) => Ok(reply),
        _ => Err(io::Error::other(
            "ledger authority returned an unexpected reply",
        )),
    }
}

/// Decide one call where controller state lives.
async fn authority(context: &Context, operation: GuestOperation) -> io::Result<GuestReply> {
    authority_waiting(context, operation, Duration::ZERO).await
}

/// Decide one call, letting an empty ledger read wait up to `wait` for an append.
async fn authority_waiting(
    context: &Context,
    operation: GuestOperation,
    wait: Duration,
) -> io::Result<GuestReply> {
    let wait = wait.min(MAX_DECISION_WAIT);
    let call = GuestCall {
        instance: context.instance.id,
        attempt: context.instance.attempt,
        operation,
        wait_millis: wait.as_millis() as u64,
    };
    let decided = async {
        match &context.endpoint {
            Endpoint::Local(socket) => Client::new(socket.clone()).post("/v1/guest", &call).await,
            Endpoint::Worker => {
                let session = (*context.session.borrow()).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::NotConnected, "worker is disconnected")
                })?;
                crate::cluster::guest::call(&context.root, session, call).await
            }
        }
    };
    tokio::time::timeout(AUTHORITY_TIMEOUT + wait, decided)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "guest authority timed out"))?
}
