pub(crate) mod calls;
mod traffic;

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
    sync::Arc,
    time::Duration,
};

use capsid_client::Stream;
use capsid_cluster_protocol::{EDGE_ALPN, EXECUTION_BODY_LIMIT, sessions::Node};
use capsid_core::{IgnoreNotFound as _, diagnostic, len_u64};
use capsid_edge::{Calling, Connected, Connecting, Upstream, Waiting};
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    net::{self, read_frame, write_frame},
};
use capsid_membership::{MemberLink, load_membership, p2p};
use capsid_model::{
    NodeId, ProjectId, RouteId, WorkloadId,
    cluster::{Role, WorkerSession},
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
    edge::{calls::RouteCallRequest, traffic::Uncounted},
    private_calls::CallCounter,
};

// How long a replica's worker may take before the edge tries another replica.
const BACKEND_TIMEOUT: Duration = Duration::from_millis(750);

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

    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub edges: BTreeSet<NodeId>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Serving {
    pub table: Table,

    pub ingress: BTreeMap<NodeId, Ingress>,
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

impl Share {
    // `controllers` are the nodes that hold everything anyway. Any other worker
    // gets the routes and keys of every project only if an operator allowed it.
    pub(crate) fn compile(
        store: &ControllerStore,
        nodes: &[Node],
        controllers: &BTreeSet<NodeId>,
        node: NodeId,
        now: UnixMillis,
    ) -> Result<Self> {
        let allowed = store.edge_nodes()?;
        // Workers that are on their way to a new leader keep their part.
        let returning = store.commits().workers_returning();
        let present = |node: &&Node, required: &[Capability]| {
            node.serves(required) || returning && node.returning && node.reported(required)
        };
        let edges: BTreeSet<NodeId> = nodes
            .iter()
            .filter(|node| present(node, &[]))
            .filter(|node| {
                node.report
                    .as_ref()
                    .is_some_and(|report| report.edge.is_some())
            })
            .map(|node| node.id)
            .filter(|id| allowed.contains(id) || controllers.contains(id))
            .collect();
        let ports = store.edge_ports(node)?;
        let serving = edges
            .contains(&node)
            .then(|| -> Result<Serving> {
                let reachable: BTreeMap<_, _> = nodes
                    .iter()
                    .filter(|node| present(node, &[]))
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
                    if let Destination::Service { backends, .. } = &mut route.to {
                        backends.retain(|backend| {
                            reachable.get(&backend.node).is_some_and(|address| {
                                ingress.insert(backend.node, *address);
                                true
                            })
                        });
                    }
                }
                Ok(Serving { table, ingress })
            })
            .transpose()?;
        Ok(Self {
            serving,
            edges: if ports.is_empty() {
                BTreeSet::new()
            } else {
                edges
            },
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

    fn port(&self, call: &Call) -> Option<&Exposed> {
        self.ports
            .iter()
            .find(|exposed| exposed.backend == call.backend && exposed.port == call.port)
    }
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

    pub(crate) fn replace(&self, share: Share) -> Result<()> {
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
            .map(|serving| serving.table.clone())
            .unwrap_or_default(),
    )
}

// What an edge asks of a replica's worker for one request.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
    backend: Endpoint,
    port: NonZeroU16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Answer {
    Open,
    Full,
}

// The edge's way to replicas through their workers.
pub(crate) struct Replicas {
    shares: Shares,
    calls: CallCounter,
    link: MemberLink,
    session: watch::Receiver<Option<WorkerSession>>,
}

impl Replicas {
    pub(crate) fn new(
        shares: Shares,
        calls: CallCounter,
        link: MemberLink,
        session: watch::Receiver<Option<WorkerSession>>,
    ) -> Self {
        Self {
            shares,
            calls,
            link,
            session,
        }
    }

    async fn dial(&self, call: Call) -> Result<Connected> {
        let root = &self.shares.root;
        let member = load_membership(root, Role::Worker)?;
        let share = self.shares.current();
        let ingress = share
            .serving
            .as_ref()
            .and_then(|serving| serving.ingress.get(&call.backend.node))
            .copied()
            .ok_or_else(|| Error::busy("the replica's worker can't be reached"))?;
        let socket = p2p::connect_data(root, ingress).await?;
        let mut stream = capsid_cluster_protocol::connect_worker(
            &member.cluster,
            member.credentials(),
            call.backend.node,
            EDGE_ALPN,
            socket,
        )
        .await?;
        write_frame(&mut stream, &call).await?;
        Ok(match read_frame(&mut stream).await? {
            Answer::Open => Connected::Open(Box::new(stream)),
            Answer::Full => Connected::Full,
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
                BACKEND_TIMEOUT,
                "connection to a replica",
                self.dial(Call { backend, port }),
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
}

// Takes a request from an edge to a replica on this worker. Only this worker
// sees the requests of every edge, so the limit is checked here.
pub(crate) async fn incoming<T>(
    root: StateRoot,
    shares: Shares,
    calls: CallCounter,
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
    // Before it reads the share, so that a drain cannot miss it.
    let open = calls.open_from_edge(call.backend.attempt);
    let share = shares.current();
    if !share.edges.contains(&edge) {
        return Err(Error::denied("the worker may not be an edge"));
    }

    let exposed = share
        .port(&call)
        .ok_or_else(|| Error::denied("no route leads to the port"))?;
    if open.position() > exposed.max_concurrency {
        write_frame(&mut stream, &Answer::Full).await?;
        return Ok(());
    }

    let node = member.certificate.member.node;
    let guest = task::spawn_blocking(move || {
        let backend = Backend {
            node,
            instance: call.backend.instance,
            attempt: call.backend.attempt,
            port: call.port,
        };
        backend.open(&root, |running| {
            if !running.instance.spec.exposed_ports.contains(&call.port) {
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
