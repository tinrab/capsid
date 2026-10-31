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

use axum::http::{HeaderValue, Response, StatusCode};
use http_body_util::Full;
use hyper::{body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde_json::Value;
use tokio::{
    net::{UnixListener, UnixStream},
    sync::{Semaphore, watch},
    task::{JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;

use cell_protocol::guest::PORT;

use super::{ChildOperation, GuestCall, GuestOperation, GuestReply, MAX_DECISION_WAIT};
use crate::{
    client::Client,
    cluster::{guest, sessions::Session},
    domain::{AttemptId, DesiredState, Instance, NodeId, ProcessIdentity, Runtime},
    error::{BoundaryError, Category},
    host,
    ledger::MAX_ENTRY_BYTES,
    supervisor::RuntimeMode,
    workspace::storage,
};

mod routes;
use routes::route;

/// Largest child definition a guest may send.
const MAX_DEFINITION_BYTES: usize = 64 * 1024;
/// Header carrying the lease token while a lease is held.
pub const LEASE_HEADER: &str = "x-cell-lease";
/// Longest a guest read waits for new entries.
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
    /// The peer user a VMM connects as. A container's agent connects as the
    /// container's root, so only its process identity is checked.
    peer_uid: Option<u32>,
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
                        storage::execution_endpoint(&directory, &value)
                    })
                    .await;
                    // The VM may not be live yet; the next reconcile retries.
                    let Ok(Ok((channel, process))) = located else {
                        continue;
                    };
                    let path = channel.listener(PORT);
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
                        peer_uid: match instance.spec.runtime {
                            Runtime::Firecracker => Some(uid),
                            Runtime::Docker => None,
                        },
                        instance,
                        process,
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
    if context.peer_uid.is_some_and(|uid| peer.uid() != uid)
        || peer.pid().and_then(|pid| u32::try_from(pid).ok()) != Some(context.process.pid)
        || !host::process_is_live(&context.process)?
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

/// Decide one call where controller state lives.
async fn authority(context: &Context, operation: GuestOperation) -> io::Result<GuestReply> {
    // A ledger read may wait there for an append before it replies.
    let timeout = AUTHORITY_TIMEOUT + operation.wait();
    let call = GuestCall {
        instance: context.instance.id,
        attempt: context.instance.attempt,
        operation,
    };
    let decided = async {
        match &context.endpoint {
            Endpoint::Local(socket) => Client::new(socket.clone()).post("/v1/guest", &call).await,
            Endpoint::Worker => {
                let session = (*context.session.borrow()).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::NotConnected, "worker is disconnected")
                })?;
                guest::call(&context.root, session, call).await
            }
        }
    };
    tokio::time::timeout(timeout, decided)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "guest authority timed out"))?
}
