mod routes;

use std::{collections::BTreeMap, fs, path::PathBuf, sync::Arc, time::Duration};

use capsid_client::Client;
use capsid_core::{ErrorReport, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, net};
use capsid_model::{
    AttemptId, Instance, Isolation, ProcessIdentity, Runtime, RuntimeMode, api::route,
    cluster::WorkerSession, ledger::MAX_ENTRY_BYTES,
};
use capsid_protocol::ports;
use capsid_worker::InstanceFeed;
use capsid_workspace_host::storage;
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use tokio::{
    net::{UnixListener, UnixStream},
    sync::{Semaphore, watch},
};
use tokio_util::sync::CancellationToken;

use crate::{GuestCall, GuestOperation, GuestReply, calls};

const MAX_DEFINITION_BYTES: usize = 64 * 1024;

const ATTACH_INTERVAL: Duration = Duration::from_millis(500);

const MAX_COMMAND_BYTES: usize = 64 * 1024;

const AUTHORITY_TIMEOUT: Duration = Duration::from_secs(10);

const HEADER_TIMEOUT: Duration = Duration::from_secs(10);

// One ledger entry plus room for the request line and headers around it.
const MAX_BUFFER_BYTES: usize = MAX_ENTRY_BYTES + 16 * 1024;

const HOST_CONNECTIONS: usize = 256;

// A ledger read can hold its connection for 30 seconds, so each guest gets its
// own share of the host's connections and cannot hold all of them.
const GUEST_CONNECTIONS: usize = 16;

const MAX_LISTENERS: usize = 256;

const UNKNOWN_ENDPOINT: &str = "unknown local Capsid endpoint";

#[derive(Clone)]
pub enum Endpoint {
    Local(PathBuf),

    Worker,
}

pub struct Service {
    handle: InstanceFeed,
    session: watch::Sender<Option<WorkerSession>>,
    task: ServiceTask<Error>,
}

#[derive(Clone)]
struct Context {
    root: PathBuf,
    endpoint: Endpoint,
    session: watch::Receiver<Option<WorkerSession>>,
    instance: Instance,
    process: ProcessIdentity,

    peer_uid: Option<u32>,
}

impl Service {
    pub fn start(root: PathBuf, mode: RuntimeMode, endpoint: Endpoint) -> Self {
        let (instances, mut updates) = watch::channel(Vec::<Instance>::new());
        let (session, current) = watch::channel(None);
        let task = ServiceTask::<Error>::spawn("guest gateway", move |stopping| async move {
            let mut listeners = BTreeMap::<AttemptId, ServiceTask<Error>>::new();
            let host_permits = Arc::new(Semaphore::new(HOST_CONNECTIONS));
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
                    let path = channel.listener(ports::GUEST_API);
                    let uid = if mode == RuntimeMode::Jailed {
                        capsid_host::NOBODY
                    } else {
                        rustix::process::geteuid().as_raw()
                    };
                    let listener = match net::bind_socket_for(&path, uid) {
                        Ok(listener) => listener,
                        Err(error) => {
                            diagnostic::error!(
                                "guest gateway {}: {}",
                                instance.attempt,
                                error.report()
                            );
                            continue;
                        }
                    };
                    let attempt = instance.attempt;
                    let context = Arc::new(Context {
                        root: root.clone(),
                        endpoint: endpoint.clone(),
                        session: current.clone(),
                        peer_uid: match instance.spec.runtime {
                            // The host runtime's root is this user.
                            Runtime::Firecracker | Runtime::Host => Some(uid),
                            Runtime::Docker => None,
                        },
                        instance,
                        process,
                    });
                    let host_permits = Arc::clone(&host_permits);
                    let task =
                        ServiceTask::spawn("guest gateway listener", move |stop| async move {
                            accept(listener, path, context, host_permits, stop).await;
                            Ok(())
                        });
                    listeners.insert(attempt, task);
                }
            }
            Ok(())
        });
        Self {
            handle: InstanceFeed::new(instances),
            session,
            task,
        }
    }

    pub fn handle(&self) -> InstanceFeed {
        self.handle.clone()
    }

    pub fn update(&self, session: Option<WorkerSession>) {
        self.session.send_replace(session);
    }

    pub async fn shutdown(self) {
        if let Err(error) = self.task.shutdown().await {
            diagnostic::error!("guest gateway: {}", error.report());
        }
    }
}

async fn accept(
    listener: UnixListener,
    path: PathBuf,
    context: Arc<Context>,
    host_permits: Arc<Semaphore>,
    stop: CancellationToken,
) {
    let attempt = context.instance.attempt;
    let result = net::serve_with_permits(
        listener,
        Arc::new(Semaphore::new(GUEST_CONNECTIONS)),
        stop,
        "guest gateway connection failed",
        || diagnostic::warning!("guest gateway {attempt}: guest connection limit reached"),
        move |stream| {
            let context = Arc::clone(&context);
            let host = Arc::clone(&host_permits).try_acquire_owned();
            async move {
                let Ok(_host) = host else {
                    return Err(Error::busy("host connection limit reached"));
                };
                serve(context, stream).await
            }
        },
    )
    .await;
    if let Err(error) = result {
        diagnostic::error!("guest gateway: {}", error.report());
    }

    let _ = fs::remove_file(path);
}

async fn serve(context: Arc<Context>, stream: UnixStream) -> Result<()> {
    let peer = stream.peer_cred()?;
    let pid = peer.pid().and_then(|pid| u32::try_from(pid).ok());
    if context.peer_uid.is_some_and(|uid| peer.uid() != uid)
        || !pid.is_some_and(|pid| owned(&context, pid))
        || !capsid_host::process_is_live(&context.process)?
    {
        return Err(Error::denied("guest connection is not the owned VMM"));
    }
    // One request per connection. A guest's close does not reach this side
    // through the VMM's vsock, so a kept-alive connection would never end and
    // would hold its guest and host connection slots forever.
    http1::Builder::new()
        .keep_alive(false)
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT)
        .max_buf_size(MAX_BUFFER_BYTES)
        .serve_connection(
            TokioIo::new(stream),
            TowerToHyperService::new(routes::router(context)),
        )
        .await
        .map_err(|error| Error::internal("guest gateway connection failed").with_source(error))
}

fn owned(context: &Context, peer: u32) -> bool {
    if peer == context.process.pid {
        return true;
    }
    // Under gVisor the gofer, not the sandbox Docker reports, opens host
    // sockets for the container. Both are children of the container's own
    // shim, which runs nothing else.
    context.instance.spec.isolation == Isolation::Gvisor
        && matches!(
            (
                capsid_host::parent_pid(peer),
                capsid_host::parent_pid(context.process.pid),
            ),
            (Ok(parent), Ok(shim)) if parent == shim && shim > 1
        )
}

async fn authority(context: &Context, operation: GuestOperation) -> Result<GuestReply> {
    // A ledger read may wait there for an append before it replies.
    let timeout = AUTHORITY_TIMEOUT + operation.wait();
    let call = GuestCall {
        instance: context.instance.id,
        attempt: context.instance.attempt,
        operation,
    };
    let decided = async {
        match &context.endpoint {
            Endpoint::Local(socket) => Ok(Client::new(socket.clone())
                .post(route::GUEST, &call)
                .await?),
            Endpoint::Worker => {
                let session = (*context.session.borrow())
                    .ok_or_else(|| Error::internal("worker is disconnected"))?;
                Ok(calls::call(&context.root, session, call).await?)
            }
        }
    };
    capsid_host::with_deadline(timeout, "guest authority", decided).await?
}
