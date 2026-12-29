mod api;
mod buckets;
mod calls;
mod children;
mod durables;
mod kinds;
mod ledgers;
mod request;
mod routes;
mod s3;
mod scripts;
mod storage;

use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use capsid_core::{
    procfs,
    units::{KIB, bytes_usize},
};
use capsid_durable_storage::Shards;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, with_deadline};
use capsid_membership::MemberLink;
use capsid_model::{Instance, Runtime, RuntimeMode, cluster::WorkerSession};
use capsid_protocol::{guest, ports};
use capsid_workspace_host::{Attempt, AttemptGateway, GatewayService, Peer};
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use tokio::{net::UnixStream, sync::watch};

use crate::{
    GuestCall, GuestOperation, GuestReply, Streams,
    blobs::Holders,
    calls::GuestCallRequest,
    durables::Owners,
    gateway::s3::Multiparts,
    ledgers::{LedgerCalls, MAX_APPEND_BODY},
};

const MAX_DEFINITION_BYTES: usize = bytes_usize(64 * KIB);

const ATTACH_INTERVAL: Duration = Duration::from_millis(500);

const MAX_COMMAND_BYTES: usize = bytes_usize(64 * KIB);

const AUTHORITY_TIMEOUT: Duration = Duration::from_secs(10);

const HEADER_TIMEOUT: Duration = Duration::from_secs(10);

// One append plus room for the request line and headers around it.
const MAX_BUFFER_BYTES: usize = MAX_APPEND_BODY + bytes_usize(16 * KIB);

const HOST_CONNECTIONS: usize = 4096;

// A ledger read can hold its connection for 30 seconds, so each guest gets its
// own share of the host's connections and cannot hold all of them.
const GUEST_CONNECTIONS: usize = 16;

// A script host serves many requests at once, and each body that a script
// streams through the gateway holds a connection for as long as it takes.
const SCRIPT_HOST_CONNECTIONS: usize = guest::MAX_CONNECTIONS;

const MAX_LISTENERS: usize = 256;

// The launcher, `runsc`, and the sandbox or gofer, with room for a process that
// `runsc` puts between them.
const GVISOR_PROCESS_DEPTH: usize = 5;

const UNKNOWN_ENDPOINT: &str = "unknown local Capsid endpoint";

// The other workers that a guest's calls reach: the owners of durable shards,
// the replicas of ledgers, and the holders of blobs.
pub struct Peers {
    pub owners: Arc<dyn Owners>,

    pub ledgers: Arc<dyn LedgerCalls>,

    pub holders: Arc<dyn Holders>,
}

pub fn start(
    root: StateRoot,
    mode: RuntimeMode,
    link: MemberLink,
    streams: Streams,
    shards: Shards,
    peers: Peers,
) -> GatewayService {
    let Peers {
        owners,
        ledgers,
        holders,
    } = peers;
    GatewayService::start(root.clone(), mode, HOST_CONNECTIONS, |session| Gateway {
        root,
        link,
        session,
        streams,
        shards,
        owners,
        ledgers,
        holders,
        multiparts: Multiparts::default(),
    })
}

struct Gateway {
    root: StateRoot,

    link: MemberLink,

    session: watch::Receiver<Option<WorkerSession>>,

    streams: Streams,

    // The durable shards this worker keeps, which owners commit to and read
    // from here, without a controller in the way.
    shards: Shards,

    owners: Arc<dyn Owners>,

    ledgers: Arc<dyn LedgerCalls>,

    // The workers that hold the bytes of buckets' objects.
    holders: Arc<dyn Holders>,

    // The S3 multipart uploads in progress, whose parts are on their holders.
    multiparts: Multiparts,
}

// What a request to the gateway reaches: the gateway and the attempt whose
// VMM sent it.
struct Context {
    gateway: Arc<Gateway>,

    attempt: Arc<Attempt>,

    // The script a script host's request acts for, from `SCRIPT_HEADER`; a
    // connection carries one request.
    script: OnceLock<String>,
}

impl Context {
    // Whom `capsid-caller` names to what the guest calls.
    fn caller(&self) -> String {
        match self.script.get() {
            Some(script) => format!("script/{script}"),
            None => format!("instance/{}", self.attempt.instance.spec.name),
        }
    }
}

impl AttemptGateway for Gateway {
    const NAME: &'static str = "guest gateway";

    const PORT: u32 = ports::GUEST_API;

    const MAX_ATTEMPTS: usize = MAX_LISTENERS;

    // A function's sandbox reports its calls before it ends.
    const SERVES_STOPPING: bool = true;

    fn connections(&self, instance: &Instance) -> usize {
        if instance.script_host {
            SCRIPT_HOST_CONNECTIONS
        } else {
            GUEST_CONNECTIONS
        }
    }

    // The host runtime's root is the socket's owner, as Firecracker's VMM
    // is; a container's process runs as the container's user, and gVisor's as
    // root or the daemon's user, so only their pids are checked.
    fn admits(&self, attempt: &Attempt, peer: Peer) -> Result<bool> {
        let uid = match attempt.instance.spec.runtime {
            Runtime::Firecracker | Runtime::Host => peer.uid == attempt.uid,
            Runtime::Gvisor | Runtime::Docker => true,
        };
        Ok(uid && peer.pid.is_some_and(|pid| owned(attempt, pid)))
    }

    async fn serve(self: Arc<Self>, attempt: Arc<Attempt>, stream: UnixStream) -> Result<()> {
        let context = Arc::new(Context {
            gateway: self,
            attempt,
            script: OnceLock::new(),
        });
        // One request per connection, since the context names the script it acts
        // for.
        http1::Builder::new()
            .keep_alive(false)
            .timer(TokioTimer::new())
            .header_read_timeout(HEADER_TIMEOUT)
            .max_buf_size(MAX_BUFFER_BYTES)
            .serve_connection(
                TokioIo::new(stream),
                TowerToHyperService::new(routes::router(context)),
            )
            .with_upgrades()
            .await
            .map_err(|error| Error::internal("guest gateway connection failed").with_source(error))
    }
}

// Whether `peer` is the attempt's process or, on gVisor, one that its launcher
// started: the sandbox or the gofer opens host sockets for the guest.
fn owned(attempt: &Attempt, peer: u32) -> bool {
    let depth = match attempt.instance.spec.runtime {
        Runtime::Gvisor => GVISOR_PROCESS_DEPTH,
        Runtime::Firecracker | Runtime::Docker | Runtime::Host => 0,
    };
    let mut process = peer;
    for _ in 0..depth {
        if process == attempt.process.pid {
            return true;
        }

        match procfs::stat(process) {
            Ok(stat) if stat.parent > 1 => process = stat.parent,
            _ => return false,
        }
    }
    process == attempt.process.pid
}

// The guest authority's answer to an operation, as the kind of reply it gives.
async fn ask<T: TryFrom<GuestReply, Error = Error>>(
    context: &Context,
    operation: GuestOperation,
) -> Result<T> {
    // A ledger read may wait there for an append before it replies.
    let timeout = AUTHORITY_TIMEOUT + operation.wait();
    let (gateway, instance) = (&context.gateway, &context.attempt.instance);
    let call = GuestCall {
        instance: instance.id,
        attempt: instance.attempt,
        script: context.script.get().cloned(),
        operation,
    };
    let decided = async {
        let session = (*gateway.session.borrow())
            .ok_or_else(|| Error::busy("the worker has no connection to a controller"))?;
        gateway.link.call(&GuestCallRequest { session, call }).await
    };
    let reply: GuestReply = with_deadline(timeout, "guest authority", decided).await??;
    reply.try_into()
}
