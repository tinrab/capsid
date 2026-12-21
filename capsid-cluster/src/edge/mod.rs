pub(crate) mod addresses;
pub(crate) mod api;
pub(crate) mod calls;
pub(crate) mod certificates;
pub(crate) mod passes;
mod traffic;

use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
    num::NonZeroU16,
    sync::Arc,
    time::Duration,
};

use capsid_client::{Attachment, Stream};
use capsid_cluster_protocol::{
    API_PROTOCOL, EDGE_ALPN, EXECUTION_BODY_LIMIT, Route, sessions::Node,
};
use capsid_core::{IgnoreNotFound as _, diagnostic, len_u64};
use capsid_durable_storage::Shards;
use capsid_edge::{
    Calling, Challenging, Connected, Connecting, Entering, Managed, Opening, Syncing, Upstream,
    Waiting,
};
use capsid_error::{Error, Result};
use capsid_guest_gateway::durables::Sender;
use capsid_host::{
    StateRoot,
    net::{self, read_frame, write_frame},
    secret::Keyring,
};
use capsid_membership::{MemberLink, load_membership, p2p};
use capsid_model::{
    NodeId, ProjectId, RouteId, WorkloadId,
    cluster::{REGION_LABEL, Role, WorkerSession},
    durable::ObjectCall,
    edge::{Destination, Exposed, Table, Used, calls::RouteCall},
    private_network::Endpoint,
    time::UnixMillis,
};
use capsid_placement::node::{Capability, Ingress};
use capsid_protocol::{ContentDigest, forwarding};
use capsid_proxy::backend::Backend;
use capsid_store::ControllerStore;
use serde::{Deserialize, Serialize};
use tokio::{net::UnixStream, sync::watch, task};
use tokio_rustls::server;

use crate::{
    durables,
    edge::{
        addresses::{AddressView, Credential, Order},
        api::EdgeApiRequest,
        calls::RouteCallRequest,
        certificates::Keeper,
        passes::EnterRequest,
        traffic::Uncounted,
    },
    private_calls::CallCounter,
};

// How long a replica's worker may take before the edge tries another replica.
const BACKEND_TIMEOUT: Duration = Duration::from_millis(750);

// For a worker in another region: connecting takes three round trips.
const FAR_BACKEND_TIMEOUT: Duration = Duration::from_secs(3);

// The leader holds a question for at most `MAX_DECISION_WAIT` of it.
const LEADER_TIMEOUT: Duration = Duration::from_secs(15);

// Beside the private routes, which may take as much, in the reply to a poll.
const MAX_SHARE_BYTES: usize = EXECUTION_BODY_LIMIT / 4;

// Leaves room for the addresses and ports in the same share.
const MAX_TABLE_BYTES: usize = MAX_SHARE_BYTES / 4 * 3;

// What a worker holds of the edge. It keeps it on disk, so that requests go on
// without a leader.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Share {
    // For a worker that runs an edge and may.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub serving: Option<Serving>,

    // The ports on this worker that the edges below may reach.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<Exposed>,

    // The edges that may reach this worker's ports and the owners of
    // durable shards here.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub edges: BTreeSet<NodeId>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Serving {
    pub table: Table,

    pub ingress: BTreeMap<NodeId, Ingress>,

    // The workers in `ingress` that are in another region than the edge.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub far: BTreeSet<NodeId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub addresses: Vec<Order>,
}

// Workers that are on their way to a new leader keep their part.
fn present(store: &ControllerStore, node: &Node, required: &[Capability]) -> bool {
    node.serves(required)
        || store.commits().workers_returning() && node.returning && node.reported(required)
}

fn region(nodes: &[Node], node: NodeId) -> Option<&str> {
    let node = nodes.iter().find(|known| known.id == node)?;
    let scheduling = node.report.as_ref()?.scheduling.as_ref()?;
    scheduling.labels.get(REGION_LABEL)
}

// Those of `workers` in another region than `node`. One that doesn't say where
// it is counts as near.
pub(crate) fn far_from(
    nodes: &[Node],
    node: NodeId,
    workers: impl Iterator<Item = NodeId>,
) -> BTreeSet<NodeId> {
    let Some(here) = region(nodes, node) else {
        return BTreeSet::new();
    };
    workers
        .filter(|id| region(nodes, *id).is_some_and(|region| region != here))
        .collect()
}

// The workers that last said they run an edge, and may. `controllers` are the
// nodes that hold everything anyway. Any other worker gets the routes and keys
// of every project only if an operator allowed it.
fn edges<'a>(
    store: &ControllerStore,
    nodes: &'a [Node],
    controllers: &BTreeSet<NodeId>,
) -> Result<Vec<&'a Node>> {
    let allowed = store.edge_nodes()?;
    Ok(nodes
        .iter()
        .filter(|node| node.reported(&[]))
        .filter(|node| {
            node.report
                .as_ref()
                .is_some_and(|report| report.edge.is_some())
        })
        .filter(|node| allowed.contains(&node.id) || controllers.contains(&node.id))
        .collect())
}

impl Share {
    pub(crate) fn compile(
        store: &ControllerStore,
        keyring: &Keyring,
        nodes: &[Node],
        controllers: &BTreeSet<NodeId>,
        node: NodeId,
        now: UnixMillis,
    ) -> Result<Self> {
        let edges: BTreeSet<NodeId> = edges(store, nodes, controllers)?
            .into_iter()
            .filter(|node| present(store, node, &[]))
            .map(|node| node.id)
            .collect();
        let ports = store.edge_ports(node)?;
        let serving = edges
            .contains(&node)
            .then(|| -> Result<Serving> {
                let reachable: BTreeMap<_, _> = nodes
                    .iter()
                    .filter(|node| present(store, node, &[]))
                    .filter_map(|node| {
                        let report = node.report.as_ref().filter(|r| r.serves_ingress())?;
                        Some((node.id, report.ingress?))
                    })
                    .filter(|(id, ingress)| *id == node || ingress.destination().is_some())
                    .collect();
                let mut table = store.edge_table(now)?;
                fit(&mut table, MAX_TABLE_BYTES, |project| {
                    Ok(store.edge_owner(project)?)
                })?;
                let mut ingress = BTreeMap::new();
                for route in &mut table.routes {
                    match &mut route.to {
                        Destination::Service { backends, .. } => {
                            backends.retain(|backend| {
                                reachable.get(&backend.node).is_some_and(|address| {
                                    ingress.insert(backend.node, *address);
                                    true
                                })
                            });
                        }
                        // A shard whose owner can't be reached waits as one
                        // without an owner does.
                        Destination::Durable { shards, .. } => {
                            for shard in shards {
                                let address = shard
                                    .owner
                                    .and_then(|owner| reachable.get(&owner.node).copied());
                                match (shard.owner, address) {
                                    (Some(owner), Some(address)) => {
                                        ingress.insert(owner.node, address);
                                    }
                                    _ => shard.owner = None,
                                }
                            }
                        }
                        Destination::Function { .. } | Destination::Api | Destination::Missing => {}
                    }
                }

                let addresses =
                    AddressView::create(store, nodes, controllers)?.orders(store, keyring, node)?;
                Ok(Serving {
                    table,
                    far: far_from(nodes, node, ingress.keys().copied()),
                    ingress,
                    addresses,
                })
            })
            .transpose()?;
        // Edges reach this worker for its ports and for the shards that its
        // script hosts own.
        let reached = !ports.is_empty() || store.owns_durable_shards(node)?;
        Ok(Self {
            serving,
            edges: if reached { edges } else { BTreeSet::new() },
            ports,
        })
    }

    pub(crate) fn digest(&self) -> Result<ContentDigest> {
        let bytes = serde_json::to_vec(self)?;
        if bytes.len() > MAX_SHARE_BYTES {
            return Err(Error::quota_exceeded(format!(
                "the routes and keys of the edge take {} bytes, more than the {MAX_SHARE_BYTES} an edge holds",
                bytes.len()
            )));
        }
        Ok(ContentDigest::of(&bytes))
    }

    pub(crate) fn load(root: &StateRoot) -> Result<Option<Self>> {
        // The stored file ends in a newline.
        let limit = len_u64(MAX_SHARE_BYTES) + 1;
        Ok(capsid_host::read_json_within(&root.edge_share(), limit).ignore_not_found()?)
    }

    pub(crate) fn store(&self, root: &StateRoot) -> Result<()> {
        Ok(capsid_host::atomic_json(&root.edge_share(), self)?)
    }

    // A leader whose keyring is sealed can't tell the passwords again.
    fn keep_passwords(&mut self, held: &Self) {
        let (Some(serving), Some(held)) = (&mut self.serving, &held.serving) else {
            return;
        };
        for order in &mut serving.addresses {
            if order.credential == Credential::Sealed
                && let Some(held) = held.addresses.iter().find(|held| held.id == order.id)
            {
                order.credential = held.credential.clone();
            }
        }
    }

    fn port(&self, backend: Endpoint, port: NonZeroU16) -> Option<&Exposed> {
        self.ports
            .iter()
            .find(|exposed| exposed.backend == backend && exposed.port == port)
    }
}

// A table that is too large would reach no edge, and neither would the removal
// of a key. The projects that take the most leave it, until the rest fits.
pub(crate) fn fit(
    table: &mut Table,
    most: usize,
    owner: impl Fn(ProjectId) -> Result<ProjectId>,
) -> Result<()> {
    let mut sizes: BTreeMap<ProjectId, usize> = BTreeMap::new();
    for route in &table.routes {
        *sizes.entry(owner(route.project)?).or_default() += serde_json::to_vec(route)?.len();
    }

    for (digest, key) in &table.keys {
        let bytes = digest.len() + serde_json::to_vec(key)?.len();
        *sizes.entry(owner(key.project)?).or_default() += bytes;
    }

    let mut dropped = BTreeSet::new();
    while sizes.values().sum::<usize>() > most {
        let Some(largest) = sizes
            .iter()
            .max_by_key(|(_, bytes)| **bytes)
            .map(|(owner, _)| *owner)
        else {
            break;
        };
        diagnostic::error!(
            "the routes of project {largest} and those below it take too much room, so no edge serves them"
        );
        sizes.remove(&largest);
        dropped.insert(largest);
    }

    if !dropped.is_empty() {
        let mut kept = BTreeMap::new();
        for project in table
            .routes
            .iter()
            .map(|route| route.project)
            .chain(table.keys.values().map(|key| key.project))
        {
            kept.insert(project, !dropped.contains(&owner(project)?));
        }

        let keeps = |project| kept.get(&project).copied().unwrap_or_default();
        table.routes.retain(|route| keeps(route.project));
        table.keys.retain(|_, key| keeps(key.project));
    }
    Ok(())
}

// The share of this worker, as it changes, and what its edge carried.
#[derive(Clone)]
pub(crate) struct Shares {
    root: StateRoot,
    pub traffic: Uncounted,
    current: Arc<watch::Sender<Arc<Share>>>,
    table: Arc<watch::Sender<Arc<Table>>>,
}

impl Shares {
    pub(crate) fn open(root: StateRoot) -> Result<Self> {
        let share = Share::load(&root)?.unwrap_or_default();
        let table = table(&share);
        Ok(Self {
            root,
            traffic: Uncounted::default(),
            current: Arc::new(watch::Sender::new(Arc::new(share))),
            table: Arc::new(watch::Sender::new(table)),
        })
    }

    pub(crate) fn replace(&self, mut share: Share) -> Result<()> {
        share.keep_passwords(&self.current());
        share.store(&self.root)?;
        self.table.send_replace(table(&share));
        self.current.send_replace(Arc::new(share));
        Ok(())
    }

    pub(crate) fn current(&self) -> Arc<Share> {
        Arc::clone(&self.current.borrow())
    }
}

fn table(share: &Share) -> Arc<Table> {
    Arc::new(
        share
            .serving
            .as_ref()
            .map_or_default(|serving| serving.table.clone()),
    )
}

// What an edge asks of a worker for one request: a replica's port, or the
// owner of a durable's shard.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Call {
    Replica { backend: Endpoint, port: NonZeroU16 },

    Durable { call: ObjectCall },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Answer {
    Open,
    Full,

    // The worker has no owner of the shard at the call's generation.
    Moved,
}

// The edge's way to replicas through their workers.
pub(crate) struct Replicas {
    shares: Shares,
    calls: CallCounter,
    link: MemberLink,
    session: watch::Receiver<Option<WorkerSession>>,
    certificates: Keeper,
}

impl Replicas {
    pub(crate) fn new(
        shares: Shares,
        calls: CallCounter,
        link: MemberLink,
        session: watch::Receiver<Option<WorkerSession>>,
    ) -> Self {
        let certificates = Keeper::open(&shares.root, link.clone(), session.clone());
        Self {
            shares,
            calls,
            link,
            session,
            certificates,
        }
    }

    fn patience(&self, node: NodeId) -> Duration {
        if self.is_far(node) {
            FAR_BACKEND_TIMEOUT
        } else {
            BACKEND_TIMEOUT
        }
    }

    async fn dial(&self, node: NodeId, call: Call) -> Result<Connected> {
        let root = &self.shares.root;
        let member = load_membership(root, Role::Worker)?;
        let share = self.shares.current();
        let ingress = share
            .serving
            .as_ref()
            .and_then(|serving| serving.ingress.get(&node))
            .copied()
            .ok_or_else(|| Error::busy("the replica's worker can't be reached"))?;
        let socket = p2p::connect_data(root, ingress).await?;
        let mut stream = capsid_cluster_protocol::connect_worker(
            &member.cluster,
            member.credentials(),
            node,
            EDGE_ALPN,
            socket,
        )
        .await?;
        write_frame(&mut stream, &call).await?;
        Ok(match read_frame(&mut stream).await? {
            Answer::Open => Connected::Open(Box::new(stream)),
            Answer::Full => Connected::Full,
            Answer::Moved => Connected::Moved,
        })
    }
}

impl Upstream for Replicas {
    fn table(&self) -> watch::Receiver<Arc<Table>> {
        self.shares.table.subscribe()
    }

    fn connect(&self, backend: Endpoint, port: NonZeroU16) -> Connecting<'_> {
        Box::pin(async move {
            capsid_host::with_deadline(
                self.patience(backend.node),
                "connection to a replica",
                self.dial(backend.node, Call::Replica { backend, port }),
            )
            .await?
        })
    }

    fn is_far(&self, node: NodeId) -> bool {
        self.shares
            .current
            .borrow()
            .serving
            .as_ref()
            .is_some_and(|serving| serving.far.contains(&node))
    }

    fn connect_durable(&self, owner: Endpoint, call: ObjectCall) -> Connecting<'_> {
        Box::pin(async move {
            capsid_host::with_deadline(
                self.patience(owner.node),
                "connection to a durable's owner",
                self.dial(owner.node, Call::Durable { call }),
            )
            .await?
        })
    }

    fn wait(&self, workload: WorkloadId) -> Waiting {
        Box::new(self.calls.wait_at_edge(workload))
    }

    fn used(&self, route: RouteId, used: Used) {
        self.shares.traffic.add(route, used);
    }

    fn answered(&self, route: RouteId, status: u16, took: Duration) {
        self.shares.traffic.answered(route, status, took);
    }

    fn call(&self, call: RouteCall) -> Calling<'_> {
        let deciding = async move {
            let session = (*self.session.borrow())
                .ok_or_else(|| Error::busy("the worker has no connection to a controller"))?;
            self.link.call(&RouteCallRequest { session, call }).await
        };
        Box::pin(async move {
            capsid_host::with_deadline(LEADER_TIMEOUT, "call through a route", deciding).await?
        })
    }

    fn open_api(&self, host: String, origin: String, client: IpAddr) -> Opening<'_> {
        Box::pin(async move {
            let session = (*self.session.borrow())
                .ok_or_else(|| Error::busy("the worker has no connection to a controller"))?;
            let root = &self.shares.root;
            let member = load_membership(root, Role::Worker)?;
            let request = EdgeApiRequest {
                session,
                host,
                origin,
                client,
            };
            let stream = capsid_cluster_protocol::upgrade_connect(
                root,
                &member.cluster,
                member.credentials(),
                Route::EdgeApi,
                API_PROTOCOL,
                &request,
            )
            .await?;
            Ok(Box::new(stream) as Attachment)
        })
    }

    fn enter(&self, host: String, ticket: String) -> Entering<'_> {
        let asking = async move {
            let session = (*self.session.borrow())
                .ok_or_else(|| Error::busy("the worker has no connection to a controller"))?;
            let request = EnterRequest {
                session,
                host,
                ticket,
            };
            self.link.call(&request).await
        };
        Box::pin(async move {
            capsid_host::with_deadline(LEADER_TIMEOUT, "a ticket for a route", asking).await?
        })
    }

    fn challenge(&self, host: String) -> Challenging<'_> {
        Box::pin(self.certificates.challenge(host))
    }

    fn certificates(&self) -> watch::Receiver<Arc<Managed>> {
        self.certificates.subscribe()
    }

    fn sync_certificates(&self) -> Syncing<'_> {
        Box::pin(async move {
            let table = Arc::clone(&self.shares.table.borrow());
            self.certificates.sync(&table).await
        })
    }
}

// Takes a request from an edge to a replica on this worker, or to the owner
// of a durable's shard. Only this worker sees the requests of every edge, so
// the limit is checked here.
pub(crate) async fn incoming<T>(
    root: StateRoot,
    shares: Shares,
    calls: CallCounter,
    shards: Shards,
    mut stream: server::TlsStream<T>,
) -> Result<()>
where
    T: Stream + 'static,
{
    let member = load_membership(&root, Role::Worker)?;
    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .ok_or_else(|| Error::denied("an edge needs a worker certificate"))?;
    let edge = capsid_identity::member_node(member.cluster.id, Role::Worker, certificate.as_ref())?;
    let call: Call = capsid_host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "request of an edge",
        read_frame(&mut stream),
    )
    .await??;
    let node = member.certificate.member.node;
    let (backend, port) = match call {
        Call::Replica { backend, port } => (backend, port),
        Call::Durable { call } => {
            if !shares.current().edges.contains(&edge) {
                return Err(Error::denied("the worker may not be an edge"));
            }

            let Ok(held) = durables::host(&root, &shards, &calls, node, &call).await else {
                write_frame(&mut stream, &Answer::Moved).await?;
                return Ok(());
            };
            write_frame(&mut stream, &Answer::Open).await?;
            let stream = durables::framed(stream);
            return durables::proxy(stream, Box::new(held), call.class, call.key, Sender::Edge)
                .await;
        }
    };
    // Before it reads the share, so that a drain cannot miss it.
    let open = calls.open_from_edge(backend.attempt);
    let share = shares.current();
    if !share.edges.contains(&edge) {
        return Err(Error::denied("the worker may not be an edge"));
    }

    let exposed = share
        .port(backend, port)
        .ok_or_else(|| Error::denied("no route leads to the port"))?;
    if open.position() > exposed.max_concurrency {
        write_frame(&mut stream, &Answer::Full).await?;
        return Ok(());
    }

    let guest = task::spawn_blocking(move || {
        let backend = Backend {
            node,
            instance: backend.instance,
            attempt: backend.attempt,
            port,
        };
        backend.open(&root, |running| {
            if !running.instance.spec.exposed_ports.contains(&port) {
                return Err(Error::denied("the replica doesn't expose the port"));
            }
            Ok(())
        })
    })
    .await??;
    let mut guest = UnixStream::from_std(guest)?;
    write_frame(&mut stream, &Answer::Open).await?;
    Ok(net::relay(&mut stream, &mut guest).await?)
}
