use std::{
    collections::BTreeMap, fs, future, io, iter, os::unix::net::UnixStream as StdUnixStream,
    sync::Mutex, time::Duration,
};

use capsid_attempt::private_network;
use capsid_client::Stream;
use capsid_cluster_protocol::{EXECUTION_BODY_LIMIT, PRIVATE_SERVICE_ALPN, sessions::Node};
use capsid_core::{IgnoreNotFound, len_u64, sync::lock};
use capsid_error::{Error, Result};
use capsid_host::{
    ServiceTask, StateRoot,
    net::{self, Policy, read_frame, write_frame},
};
use capsid_identity::Membership;
use capsid_membership::{load_membership, p2p};
use capsid_model::{
    AttemptId, InstanceId, NodeId, ServiceId,
    checkpoint::CheckpointRoute,
    cluster::Role,
    fault::CallFault,
    private_network::{CallRoute, ConnectRequest, Endpoint, Fencing, HOLD_TIMEOUT, Routes},
    publication,
    time::UnixMillis,
};
use capsid_placement::node::{Capability, Ingress};
use capsid_protocol::{
    ContentDigest,
    forwarding::{self, GUEST_TIMEOUT},
};
use capsid_proxy::backend::Backend;
use capsid_store::ControllerStore;
use capsid_worker_journal::WorkerJournal;
use serde::{Deserialize, Serialize};
use tokio::{
    net::UnixStream,
    task,
    time::{self, Instant},
};
use tokio_rustls::server;

use crate::private_calls::CallCounter;

// How long one backend's worker may take to accept a connection before the
// caller's worker tries the next; all of them share `GUEST_TIMEOUT`, which the
// only backend has for itself.
const BACKEND_TIMEOUT: Duration = Duration::from_millis(750);

// From all sandboxes of this worker; each takes up to
// `forwarding::MAX_CONNECTIONS` of them.
const MAX_CONNECTIONS: usize = 1024;

// Half of what the reply to a worker's poll may hold, which also carries its
// commands.
const MAX_TABLE_BYTES: usize = EXECUTION_BODY_LIMIT / 2;

// What a worker holds of the private service policy: the routes the
// controller compiled for it, and how to reach the workers their backends
// run on. Both ends of a connection decide from their own table, so a
// connection needs no controller, and a change applies as soon as either
// worker has it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RouteTable {
    pub routes: Routes,

    pub ingress: BTreeMap<NodeId, Ingress>,

    // The checkpoints this worker holds for others to read, or reads from
    // their holders.
    pub checkpoints: Vec<CheckpointRoute>,
}

impl RouteTable {
    // The controller's side: the routes of `node`, keeping only backends on
    // workers that serve private connections, and the ingress of every worker
    // others reach, since any of them may hold a blob of a bucket.
    pub(crate) fn compile(store: &ControllerStore, nodes: &[Node], node: NodeId) -> Result<Self> {
        // A new leader's first tables keep the backends on workers that are
        // still on their way to it.
        let returning = store.commits().workers_returning();
        let reachable: BTreeMap<_, _> = nodes
            .iter()
            .filter(|node| {
                node.serves(&[Capability::PrivateNetworks])
                    || returning && node.returning && node.reported(&[Capability::PrivateNetworks])
            })
            .filter_map(|node| {
                let report = node
                    .report
                    .as_ref()
                    .filter(|r| r.serves_private_networks())?;
                Some((node.id, report.ingress?))
            })
            .filter(|(id, ingress)| *id == node || ingress.destination().is_some())
            .collect();
        let mut routes = store.private_routes(node)?;
        let mut ingress = BTreeMap::new();
        for route in &mut routes.calls {
            route.backends.retain(|backend| {
                reachable.get(&backend.node).is_some_and(|address| {
                    ingress.insert(backend.node, *address);
                    true
                })
            });
        }

        // The script hosts here call objects whose owners run elsewhere, and
        // the owners here send commits to the shards' other replicas. Any
        // worker with an ingress serves both, private networks or not.
        let workers: BTreeMap<_, _> = nodes
            .iter()
            .filter(|node| node.reported(&[]))
            .filter_map(|node| {
                let report = node.report.as_ref().filter(|r| r.serves_ingress())?;
                Some((node.id, report.ingress?))
            })
            .filter(|(id, ingress)| *id == node || ingress.destination().is_some())
            .collect();
        for route in &routes.durables {
            // A key-fenced shard's keeper, and the worker of any of its
            // keys' sandboxes, reach every replica.
            let owned = route.fencing == Fencing::Key
                || route.owner.is_some_and(|owner| owner.node == node);
            let peers = route.owner.map(|owner| owner.node).into_iter().chain(
                owned
                    .then(|| route.replicas.iter().chain(&route.previous).copied())
                    .into_iter()
                    .flatten(),
            );
            for peer in peers {
                if let Some(address) = workers.get(&peer) {
                    ingress.insert(peer, *address);
                }
            }
        }

        // A ledger's sequencer sends to its replicas, and the workers of the
        // sandboxes that bind it call the sequencer.
        for route in &routes.ledgers {
            let sequences = route.sequencer == node;
            let peers = iter::once(route.sequencer).chain(
                sequences
                    .then(|| route.replicas.iter().chain(&route.previous).copied())
                    .into_iter()
                    .flatten(),
            );
            for peer in peers {
                if let Some(address) = workers.get(&peer) {
                    ingress.insert(peer, *address);
                }
            }
        }

        // A worker that restores a checkpoint reads it from its holder.
        let checkpoints = store.checkpoint_routes(node)?;
        for route in &checkpoints {
            if route.holder != node
                && let Some(address) = workers.get(&route.holder)
            {
                ingress.insert(route.holder, *address);
            }
        }

        // An instance here that calls durables reaches the sandbox of a key
        // on any worker, and a write or a read of a bucket's object, or a
        // copy of its blob, reaches the blob's holders on any worker.
        ingress.extend(workers);
        Ok(Self {
            routes,
            ingress,
            checkpoints,
        })
    }

    // Refuses a table that a worker could not receive.
    pub(crate) fn digest(&self) -> Result<ContentDigest> {
        let bytes = serde_json::to_vec(self)?;
        if bytes.len() > MAX_TABLE_BYTES {
            return Err(Error::quota_exceeded(format!(
                "the private routes of this worker take {} bytes, more than the {MAX_TABLE_BYTES} a worker holds; spread their callers over more workers",
                bytes.len()
            )));
        }
        Ok(ContentDigest::of(&bytes))
    }

    pub(crate) fn load(root: &StateRoot) -> Result<Option<Self>> {
        // The stored file ends in a newline.
        let limit = len_u64(MAX_TABLE_BYTES) + 1;
        Ok(capsid_host::read_json_within(&root.private_routes(), limit).ignore_not_found()?)
    }

    pub(crate) fn store(&self, root: &StateRoot) -> Result<()> {
        Ok(capsid_host::atomic_json(&root.private_routes(), self)?)
    }

    fn require(root: &StateRoot) -> Result<Self> {
        Self::load(root)?.ok_or_else(|| {
            Error::denied("this worker has no private routes yet; it gets them from its controller")
        })
    }
}

// Connects to worker `node` for `alpn`, over the ingress this worker's routes
// name for it.
pub(crate) async fn connect_peer(
    root: &StateRoot,
    node: NodeId,
    alpn: &[u8],
) -> Result<impl Stream + use<>> {
    let member = load_membership(root, Role::Worker)?;
    let ingress = RouteTable::require(root)?
        .ingress
        .get(&node)
        .copied()
        .ok_or_else(|| Error::busy(format!("this worker has no route to worker {node}")))?;
    let socket = p2p::connect_data(root, ingress).await?;
    capsid_cluster_protocol::connect_worker(
        &member.cluster,
        member.credentials(),
        node,
        alpn,
        socket,
    )
    .await
}

// What a caller's worker asks of a backend's worker for one connection.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
    source: ConnectRequest,
    service: ServiceId,
    backend: InstanceId,
    attempt: AttemptId,
}

pub struct Gateway {
    task: ServiceTask<Error>,
}

impl Gateway {
    pub fn start(root: StateRoot, calls: CallCounter) -> Result<Self> {
        let path = root.private_socket();
        let listener = net::bind_owned_socket(&path)?;
        let task = ServiceTask::spawn("private worker gateway", move |stop| async move {
            let result = net::serve_connections(
                listener,
                MAX_CONNECTIONS,
                stop,
                "private service connection denied or failed",
                move |stream| {
                    let (root, calls) = (root.clone(), calls.clone());
                    async move { outgoing(&root, &calls, stream).await }
                },
            )
            .await;
            fs::remove_file(path)?;
            Ok(result?)
        });
        Ok(Self { task })
    }

    pub fn check(&self) -> Result<()> {
        Ok(self.task.check()?)
    }

    pub async fn shutdown(self) -> Result<()> {
        self.task.shutdown().await
    }
}

async fn outgoing(root: &StateRoot, calls: &CallCounter, mut stream: UnixStream) -> Result<()> {
    let source: ConnectRequest = capsid_host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "private connection request",
        read_frame(&mut stream),
    )
    .await??;
    let member = load_membership(root, Role::Worker)?;
    let instance =
        WorkerJournal::open(&root.worker_db())?.find_execution_instance(source.instance)?;
    if instance.worker != member.certificate.member.node {
        return Err(Error::denied("private source belongs to another worker"));
    }

    private_network::verify_source(root, &instance, &source)?;
    let (mut remote, backend) = tokio::select! {
        reached = reach(root, calls, &member, &source) => reached?,
        () = closed(&stream) => return Ok(()),
    };
    write_frame(
        &mut stream,
        &forwarding::Response::new(source.attempt, true),
    )
    .await?;
    // The caller's worker holds the pieces of a delayed call, also of one
    // opened before the delay began; both workers cut one that a partition
    // comes between.
    let held = Mutex::new(None);
    let hold = || {
        let now = UnixMillis::now();
        lock(&held)
            .as_ref()
            .filter(|fault: &&CallFault| !fault.ends_at.reached_by(now))
            .and_then(|fault| fault.delay_ms)
            .map_or(Duration::ZERO, |ms| Duration::from_millis(ms.into()))
    };
    tokio::select! {
        relayed = net::relay_held(&mut stream, &mut remote, hold) => Ok(relayed?),
        () = follow(root, calls, source.instance, backend, &held) => Ok(()),
    }
}

// The fault that comes between `caller` and `backend` now, if one does.
fn fault(table: &RouteTable, caller: InstanceId, backend: InstanceId) -> Option<&CallFault> {
    let now = UnixMillis::now();
    table
        .routes
        .faults
        .iter()
        .find(|fault| fault.covers(caller, backend, now))
}

fn partition(table: &RouteTable, caller: InstanceId, backend: InstanceId) -> bool {
    fault(table, caller, backend).is_some_and(|fault| fault.delay_ms.is_none())
}

// Follows the routes while a call lasts: keeps `held` at the fault between
// `caller` and `backend`, and ends once a partition comes between them.
async fn follow(
    root: &StateRoot,
    calls: &CallCounter,
    caller: InstanceId,
    backend: InstanceId,
    held: &Mutex<Option<CallFault>>,
) {
    let mut routed = calls.watch_routes();
    loop {
        if let Ok(table) = RouteTable::require(root) {
            let found = fault(&table, caller, backend).cloned();
            if found.as_ref().is_some_and(|fault| fault.delay_ms.is_none()) {
                return;
            }

            *lock(held) = found;
        }

        if routed.changed().await.is_err() {
            return future::pending().await;
        }
    }
}

// Connects to a backend. If there is none and the service can be woken, the
// call waits until the routes name one. No byte of it has been sent before.
async fn reach(
    root: &StateRoot,
    calls: &CallCounter,
    member: &Membership,
    source: &ConnectRequest,
) -> Result<(impl Stream + use<>, InstanceId)> {
    let deadline = Instant::now() + HOLD_TIMEOUT;
    let mut waiting = None;
    let mut tried: Option<Vec<Endpoint>> = None;
    loop {
        let mut routed = calls.watch_routes();
        let table = RouteTable::require(root)?;
        let route = table.routes.call(source).ok_or_else(|| {
            Error::denied(
                "this worker's private routes do not let the caller reach that service; a new caller waits for the next update from the controller",
            )
        })?;
        if tried.as_ref() != Some(&route.backends) {
            let connected = capsid_host::with_deadline(
                GUEST_TIMEOUT,
                "private worker connection",
                connect(root, member, &table, route, source),
            )
            .await
            .map_err(Error::from)
            .flatten();
            match connected {
                Ok(remote) => return Ok(remote),
                Err(error) if route.wakes.is_none() => return Err(error),
                Err(_) => tried = Some(route.backends.clone()),
            }
        }

        let wakes = route
            .wakes
            .ok_or_else(|| Error::busy("no worker has room for a replica of the service"))?;
        if waiting.is_none() {
            waiting = Some(calls.wait(wakes)?);
        }

        tokio::select! {
            _ = routed.changed() => {}
            () = time::sleep_until(deadline) => {
                return Err(Error::timed_out("nothing that provides the private service got ready"));
            }
        }
    }
}

// Ends when the caller gives up. It sends nothing before it has an answer.
async fn closed(stream: &UnixStream) {
    while stream.readable().await.is_ok() {
        match stream.try_read(&mut [0]) {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            _ => return,
        }
    }
}

// Tries the route's backends from a random one onward, so connections spread
// over the replicas, weighted by a canary split, and moves on when a
// backend's worker refuses or does not answer.
async fn connect(
    root: &StateRoot,
    member: &Membership,
    table: &RouteTable,
    route: &CallRoute,
    source: &ConnectRequest,
) -> Result<(impl Stream + use<>, InstanceId)> {
    let canary = route.canary.as_ref();
    let backends = publication::ordered(
        route.backends.clone(),
        publication::random_turn(),
        canary.map(|canary| canary.percent),
        |backend| canary.is_some_and(|canary| canary.backends.contains(&backend.instance)),
    );

    let patience = if backends.len() > 1 {
        BACKEND_TIMEOUT
    } else {
        GUEST_TIMEOUT
    };
    let mut failure = None;
    for backend in backends {
        if partition(table, source.instance, backend.instance) {
            failure.get_or_insert_with(|| {
                Error::busy("a fault partitions the caller from the service")
            });
            continue;
        }

        let Some(ingress) = table.ingress.get(&backend.node).copied() else {
            continue;
        };
        let call = Call {
            source: source.clone(),
            service: route.service,
            backend: backend.instance,
            attempt: backend.attempt,
        };
        let attempt = capsid_host::with_deadline(
            patience,
            "private backend connection",
            dial(root, member, backend, ingress, &call),
        )
        .await;
        match attempt {
            Ok(Ok(remote)) => return Ok((remote, backend.instance)),
            Ok(Err(error)) => failure = Some(error),
            Err(error) => failure = Some(error.into()),
        }
    }
    Err(failure.unwrap_or_else(|| {
        Error::denied("private service has no ready backend this caller may reach")
    }))
}

async fn dial(
    root: &StateRoot,
    member: &Membership,
    backend: Endpoint,
    ingress: Ingress,
    call: &Call,
) -> Result<impl Stream + use<>> {
    let socket = p2p::connect_data(root, ingress).await?;
    let mut remote = capsid_cluster_protocol::connect_worker(
        &member.cluster,
        member.credentials(),
        backend.node,
        PRIVATE_SERVICE_ALPN,
        socket,
    )
    .await?;
    write_frame(&mut remote, call).await?;
    let accepted: forwarding::Response = read_frame(&mut remote).await?;
    accepted.verify(call.attempt).map_err(|error| {
        Error::denied("private backend rejected the connection").with_source(error)
    })?;
    Ok(remote)
}

pub async fn incoming<T>(
    root: StateRoot,
    calls: CallCounter,
    mut stream: server::TlsStream<T>,
) -> Result<()>
where
    T: Stream + 'static,
{
    let member = load_membership(&root, Role::Worker)?;
    let source_node = peer_worker(&root, &stream, "a private call")?;
    // A worker without routes has nothing to read a call for.
    RouteTable::require(&root)?;
    let call: Call = capsid_host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "private connection call",
        read_frame(&mut stream),
    )
    .await??;
    // Before it reads the routes, so that a drain cannot miss it.
    let _open = calls.open(call.attempt);
    let table = RouteTable::require(&root)?;
    let route = table
        .routes
        .serve(call.backend, call.attempt, call.service, call.source.port)
        .ok_or_else(|| Error::denied("this worker's private routes have no such ready backend"))?;
    let caller = Endpoint {
        instance: call.source.instance,
        attempt: call.source.attempt,
        node: source_node,
    };
    if !route.callers.contains(&caller) {
        return Err(Error::denied(
            "this worker's private routes do not admit the caller",
        ));
    }

    if partition(&table, caller.instance, call.backend) {
        return Err(Error::busy(
            "a fault partitions the caller from the service",
        ));
    }

    // A port with HTTP rules checks each request here, on the backend's
    // worker, so a caller's worker cannot skip them.
    let policy = if route.http.is_empty() {
        None
    } else {
        let identity = route
            .identities
            .get(&caller.instance)
            .cloned()
            .ok_or_else(|| Error::denied("this worker's private routes do not name the caller"))?;
        Some(Policy {
            rules: route.http.clone(),
            caller: identity,
        })
    };
    let node = member.certificate.member.node;
    let attempt = call.attempt;
    let backend = call.backend;
    let opened = {
        let root = root.clone();
        task::spawn_blocking(move || guest(&root, node, &call)).await??
    };
    let mut guest = UnixStream::from_std(opened)?;
    write_frame(&mut stream, &forwarding::Response::new(attempt, true)).await?;
    let relay = async {
        match policy {
            Some(policy) => Ok(net::serve_rules_framed(stream, guest, policy).await?),
            None => Ok(net::relay(&mut stream, &mut guest).await?),
        }
    };
    // The backend's worker only cuts a partitioned call.
    let held = Mutex::new(None);
    tokio::select! {
        relayed = relay => relayed,
        () = follow(&root, &calls, caller.instance, backend, &held) => Ok(()),
    }
}

fn guest(root: &StateRoot, node: NodeId, call: &Call) -> Result<StdUnixStream> {
    let backend = Backend {
        node,
        instance: call.backend,
        attempt: call.attempt,
        port: call.source.port,
    };
    backend.open(root, |running| {
        if running.config.spec != running.instance.spec
            || running.status.attempt != call.attempt
            || running.status.host_boot_id != capsid_host::boot_id()?
            || !capsid_host::process_is_live(&running.status.supervisor)?
            || !running
                .config
                .spec
                .private_network
                .as_ref()
                .is_some_and(|network| network.provide.iter().any(|p| p.port == call.source.port))
        {
            return Err(Error::denied(
                "private destination requires the current ready application VM",
            ));
        }
        Ok(())
    })
}

// The worker at the other end of a connection, from its certificate; `what`
// names the connection for the refusal.
pub(crate) fn peer_worker<T>(
    root: &StateRoot,
    stream: &server::TlsStream<T>,
    what: &str,
) -> Result<NodeId> {
    let member = load_membership(root, Role::Worker)?;
    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .ok_or_else(|| Error::denied(format!("{what} needs a worker certificate")))?;
    Ok(capsid_identity::member_node(
        member.cluster.id,
        Role::Worker,
        certificate.as_ref(),
    )?)
}
