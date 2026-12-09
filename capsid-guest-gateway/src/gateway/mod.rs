mod routes;

use std::{path::PathBuf, sync::Arc, time::Duration};

use capsid_client::Client;
use capsid_core::{ErrorReport, diagnostic, procfs};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot};
use capsid_model::{
    Isolation, Runtime, RuntimeMode, api::route, cluster::WorkerSession, ledger::MAX_ENTRY_BYTES,
};
use capsid_protocol::ports;
use capsid_worker::InstanceFeed;
use capsid_workspace_host::{Attempt, AttemptGateway, Peer, listen};
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use tokio::{net::UnixStream, sync::watch};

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

impl Service {
    pub fn start(root: StateRoot, mode: RuntimeMode, endpoint: Endpoint) -> Self {
        let (session, current) = watch::channel(None);
        let gateway = Gateway {
            root: root.clone(),
            endpoint,
            session: current,
        };
        let (handle, task) = listen(root, mode, Arc::new(gateway), HOST_CONNECTIONS);
        Self {
            handle,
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

struct Gateway {
    root: StateRoot,
    endpoint: Endpoint,
    session: watch::Receiver<Option<WorkerSession>>,
}

// What a request to the gateway reaches: the gateway and the attempt whose
// VMM sent it.
struct Context {
    gateway: Arc<Gateway>,
    attempt: Arc<Attempt>,
}

impl AttemptGateway for Gateway {
    const NAME: &'static str = "guest gateway";

    const PORT: u32 = ports::GUEST_API;

    const MAX_ATTEMPTS: usize = MAX_LISTENERS;

    const ATTEMPT_CONNECTIONS: usize = GUEST_CONNECTIONS;

    // The host runtime's root is the socket's owner, as Firecracker's VMM
    // is; Docker's process runs as the container's user, so only its pid is
    // checked.
    fn admits(&self, attempt: &Attempt, peer: Peer) -> Result<bool> {
        let uid = match attempt.instance.spec.runtime {
            Runtime::Firecracker | Runtime::Host => peer.uid == attempt.uid,
            Runtime::Docker => true,
        };
        Ok(uid && peer.pid.is_some_and(|pid| owned(attempt, pid)))
    }

    async fn serve(self: Arc<Self>, attempt: Arc<Attempt>, stream: UnixStream) -> Result<()> {
        let context = Arc::new(Context {
            gateway: self,
            attempt,
        });
        // One request per connection. A guest's close does not reach this
        // side through the VMM's vsock, so a kept-alive connection would never
        // end and would hold its guest and host connection slots forever.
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
}

fn owned(attempt: &Attempt, peer: u32) -> bool {
    if peer == attempt.process.pid {
        return true;
    }
    // Under gVisor the gofer, not the sandbox Docker reports, opens host
    // sockets for the container. Both are children of the container's own
    // shim, which runs nothing else.
    attempt.instance.spec.isolation == Isolation::Gvisor
        && matches!(
            (procfs::stat(peer), procfs::stat(attempt.process.pid)),
            (Ok(peer), Ok(container)) if peer.parent == container.parent && container.parent > 1
        )
}

async fn authority(context: &Context, operation: GuestOperation) -> Result<GuestReply> {
    // A ledger read may wait there for an append before it replies.
    let timeout = AUTHORITY_TIMEOUT + operation.wait();
    let (gateway, instance) = (&context.gateway, &context.attempt.instance);
    let call = GuestCall {
        instance: instance.id,
        attempt: instance.attempt,
        operation,
    };
    let decided = async {
        match &gateway.endpoint {
            Endpoint::Local(socket) => Ok(Client::new(socket.clone())
                .post(route::GUEST, &call)
                .await?),
            Endpoint::Worker => {
                let session = (*gateway.session.borrow())
                    .ok_or_else(|| Error::internal("worker is disconnected"))?;
                Ok(calls::call(&gateway.root, session, call).await?)
            }
        }
    };
    capsid_host::with_deadline(timeout, "guest authority", decided).await?
}
