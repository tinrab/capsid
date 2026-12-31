mod api;
mod buckets;
mod calls;
mod children;
mod disturbance;
mod durables;
mod kinds;
mod ledgers;
mod request;
mod routes;
mod s3;
mod scripts;
mod storage;

use std::{
    error,
    sync::{Arc, OnceLock},
    time::Duration,
};

use axum::Router;
use capsid_core::{
    procfs,
    units::{KIB, bytes_usize},
};
use capsid_durable_storage::Shards;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, with_deadline};
use capsid_ledger_storage::FollowedLedgers;
use capsid_model::{Runtime, RuntimeMode};
use capsid_protocol::{guest, ports};
use capsid_workspace_host::{Attempt, AttemptGateway, GatewayService, Peer};
use hyper::{
    Request,
    body::Incoming,
    server::conn::http1,
    service::{Service as _, service_fn},
};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use tokio::net::UnixStream;

use crate::{
    GuestCall, GuestOperation, GuestReply, Streams,
    blobs::Holders,
    durables::Owners,
    faults::CallFaults,
    gateway::{disturbance::Cut, s3::Multiparts},
    leader::Leader,
    ledgers::{LedgerCalls, MAX_ENTRY_BYTES},
};

const MAX_DEFINITION_BYTES: usize = bytes_usize(64 * KIB);

const ATTACH_INTERVAL: Duration = Duration::from_millis(500);

const MAX_COMMAND_BYTES: usize = bytes_usize(64 * KIB);

const AUTHORITY_TIMEOUT: Duration = Duration::from_secs(10);

const HEADER_TIMEOUT: Duration = Duration::from_secs(10);

// One entry plus room for the request line and headers around it.
const MAX_BUFFER_BYTES: usize = MAX_ENTRY_BYTES + bytes_usize(16 * KIB);

// Those of 14 guests with as many as they may have; the others wait.
const HOST_CONNECTIONS: usize = 4096;

// A ledger read can hold its connection for 30 seconds, so each guest gets its
// own share of the host's connections and cannot hold all of them. The agent
// makes its programs wait for theirs, so the gateway takes a few more: the
// agent's own, and those that ended there and not yet here.
const GUEST_CONNECTIONS: usize = guest::MAX_CONNECTIONS + 32;

const MAX_LISTENERS: usize = 256;

// The launcher, `runsc`, and the sandbox or gofer, with room for a process that
// `runsc` puts between them.
const GVISOR_PROCESS_DEPTH: usize = 5;

const UNKNOWN_ENDPOINT: &str = "unknown local Capsid endpoint";

// The other workers that a guest's calls reach: the owners of durable shards,
// the sequencers of ledgers, which are in the lists of their shards, and the
// holders of blobs.
pub struct Peers {
    pub owners: Arc<dyn Owners>,

    pub ledgers: Arc<dyn LedgerCalls>,

    pub followed: FollowedLedgers,

    pub holders: Arc<dyn Holders>,
}

pub fn start(
    root: StateRoot,
    mode: RuntimeMode,
    leader: Arc<dyn Leader>,
    streams: Streams,
    shards: Shards,
    faults: CallFaults,
    peers: Peers,
) -> GatewayService {
    let gateway = Gateway::new(root.clone(), leader, streams, shards, faults, peers);
    GatewayService::start(root, mode, HOST_CONNECTIONS, gateway)
}

pub struct Gateway {
    root: StateRoot,

    leader: Arc<dyn Leader>,

    streams: Streams,

    // The durable shards this worker keeps, which owners commit to and read
    // from here, without a controller in the way.
    shards: Shards,

    faults: CallFaults,

    owners: Arc<dyn Owners>,

    ledgers: Arc<dyn LedgerCalls>,

    followed: FollowedLedgers,

    // The workers that hold the bytes of buckets' objects.
    holders: Arc<dyn Holders>,

    // The S3 multipart uploads in progress, whose parts are on their holders.
    multiparts: Multiparts,
}

impl Gateway {
    pub fn new(
        root: StateRoot,
        leader: Arc<dyn Leader>,
        streams: Streams,
        shards: Shards,
        faults: CallFaults,
        peers: Peers,
    ) -> Self {
        let Peers {
            owners,
            ledgers,
            followed,
            holders,
        } = peers;
        Self {
            root,
            leader,
            streams,
            shards,
            faults,
            owners,
            ledgers,
            followed,
            holders,
            multiparts: Multiparts::default(),
        }
    }

    // The guest API for one request of the attempt's programs, since it notes
    // the script that the request acts for.
    pub fn router(self: Arc<Self>, attempt: Arc<Attempt>) -> Router {
        routes::router(Arc::new(Context {
            gateway: self,
            attempt,
            script: OnceLock::new(),
        }))
    }
}

// Answers the one request of a connection, or ends it without an answer if a
// fault cuts the call.
pub async fn serve(router: Router, stream: UnixStream) -> Result<()> {
    let service = service_fn(move |request: Request<Incoming>| {
        let answered = TowerToHyperService::new(router.clone()).call(request);
        async move {
            let response = match answered.await {
                Ok(response) => response,
                Err(never) => match never {},
            };
            match response.extensions().get::<Cut>() {
                Some(cut) => Err(*cut),
                None => Ok(response),
            }
        }
    });
    let served = http1::Builder::new()
        .keep_alive(false)
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT)
        .max_buf_size(MAX_BUFFER_BYTES)
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await;
    match served {
        Err(error) if error::Error::source(&error).is_some_and(<dyn error::Error>::is::<Cut>) => {
            Ok(())
        }
        served => served
            .map_err(|error| Error::internal("guest gateway connection failed").with_source(error)),
    }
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

    const CONNECTIONS: usize = GUEST_CONNECTIONS;

    // A function's sandbox reports its calls before it ends.
    const SERVES_STOPPING: bool = true;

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
        serve(self.router(attempt), stream).await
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
    let answering = gateway.leader.answer(call);
    let reply = with_deadline(timeout, "guest authority", answering).await??;
    reply.try_into()
}
