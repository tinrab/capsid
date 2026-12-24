pub mod fencing;

use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU16, NonZeroU64},
    time::{Duration, Instant},
};

use capsid_authority::{Commits, Order};
use capsid_cluster_protocol::{Call, Route as ClusterRoute};
use capsid_cluster_registry::{
    self as registry, Registry, Worker, controllers, ensure_capacity,
    poll::{self, generation_fits},
};
use capsid_core::IgnoreNotFound;
use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::{Certificate, PeerDigest};
use capsid_model::{
    AgentTag, AttemptId, ClusterId, NodeId, PublishedPort, WorkloadId,
    cluster::{Endpoint, Role},
    load::{Load, Reporter},
    publication::{Admission, Publication, Route, Tcp},
    time::UnixMillis,
    versions,
    workload::{Kind, Lifecycle, MAX_OWNED_REPLICAS, Revision, Workload},
};
use capsid_publication::{PublisherState, load_route};
use capsid_store::ControllerStore;
use rusqlite::params;
use serde::{Deserialize, Serialize};

use crate::ingress::{self, WorkerAddress};

const PROXY_ROUTE_BY_NODE: &str = "SELECT record FROM proxy_routes WHERE node = ?1";

const LIST_PROXY_ROUTES_BY_WORKLOAD: &str = "SELECT record FROM proxy_routes WHERE workload = ?1";

const LIST_PROXY_ROUTES: &str = "SELECT record FROM proxy_routes ORDER BY node";

const PROXY_RELAY_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM proxy_relays WHERE node = ?1)";

const PUT_PROXY_ROUTE: &str =
    "INSERT INTO proxy_routes (node, workload, record) VALUES (?1, ?2, ?3)
        ON CONFLICT(node) DO UPDATE SET record = excluded.record";

const COUNT_PROXY_ROUTES: &str = "SELECT COUNT(*) FROM proxy_routes";

const UPDATE_PROXY_ROUTE: &str = "UPDATE proxy_routes SET record = ?1 WHERE node = ?2";

const PROXY_CERTIFICATE_BY_HASH: &str =
    "SELECT c.record FROM certificates c JOIN nodes n ON n.id = c.node AND n.role = c.role
        WHERE c.sha256 = ?1 AND c.expires_at > ?2 AND n.role = 'proxy'";

pub(crate) const MAX_SERVICE_BYTES: usize = 128;

const MAX_PROXY_ROUTES: u64 = 1024;

// How long a proxy may say nothing before the workers take no connection from it.
pub const SILENCE_TTL: Duration = Duration::from_secs(300);

// The proxies that may open each published port, by its service and guest port.
pub type PortProxies = BTreeMap<(WorkloadId, NonZeroU16), BTreeSet<NodeId>>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Observation {
    Pending,
    Serving {
        epoch: NonZeroU64,
        route: Route,

        // The admission it follows.
        admission: u64,

        waiting: u32,

        connections: BTreeMap<AttemptId, u32>,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutePoll {
    pub version: u32,

    pub agent: AgentTag,

    pub sequence: NonZeroU64,

    pub last_controller_epoch: u64,

    pub service: String,

    pub ports: Vec<PublishedPort>,

    pub observation: Observation,
}

impl Call for RoutePoll {
    type Reply = RouteAssignment;

    fn route(&self) -> ClusterRoute {
        ClusterRoute::ProxyRoutes
    }
}

impl Call for Close {
    type Reply = Released;

    fn route(&self) -> ClusterRoute {
        ClusterRoute::ProxyClose
    }
}

// The controller's acknowledgement that a proxy actor released its listeners.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Released {}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Close {
    pub version: u32,

    pub agent: AgentTag,

    pub workload: Option<WorkloadId>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteAssignment {
    pub version: u32,

    pub cluster: ClusterId,

    pub node: NodeId,

    pub epoch: NonZeroU64,

    pub workload: WorkloadId,

    pub route: Route,

    pub tcp: Tcp,

    pub admission: Admission,

    pub stop: bool,

    // Where the replicas of `route` run.
    pub workers: BTreeMap<AttemptId, WorkerAddress>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub controllers: Vec<Endpoint>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    node: NodeId,

    workload: WorkloadId,

    pub ports: Vec<PublishedPort>,

    agent: AgentTag,

    epoch: NonZeroU64,

    // The route it serves. What it carries on it is not stored; see `Loads`.
    serving: Option<Route>,

    closed: bool,
}

pub fn load(connection: &rusqlite::Connection, node: NodeId) -> Result<Option<Record>> {
    Ok(records::get(connection, PROXY_ROUTE_BY_NODE, [node])?)
}

fn save(connection: &rusqlite::Connection, node: NodeId, record: &Record) -> Result<()> {
    records::execute(
        connection,
        UPDATE_PROXY_ROUTE,
        params![records::encode(record)?, node],
    )?;
    Ok(())
}

fn proxies(registry: &Registry, workload: WorkloadId) -> Result<Vec<Record>> {
    Ok(records::list(
        &registry.connection,
        LIST_PROXY_ROUTES_BY_WORKLOAD,
        [workload],
    )?)
}

pub fn merge(
    root: &StateRoot,
    store: &ControllerStore,
    workload: WorkloadId,
    publication: &mut Publication,
) -> Result<()> {
    let Some(registry) = Registry::load_if_initialized(root, store)? else {
        return Ok(());
    };
    let rows = proxies(&registry, workload)?;
    if rows.iter().all(|r| r.closed) {
        return Ok(());
    }

    let epoch = registry::controller_epoch(&registry.connection)?;
    let loads = registry.connection.commits().loads().of(workload);
    let path = root.publisher(workload).route();
    let route = load_route(&path).ignore_not_found()?;
    for row in rows.into_iter().filter(|r| !r.closed) {
        // A count stays until the proxy sends another, however old it is.
        let load = loads.get(&Reporter::Proxy { node: row.node });
        let matches = match (&row.serving, load) {
            (Some(applied), Some(received))
                if row.epoch.get() == epoch && Some(applied) == route.as_ref() =>
            {
                for (attempt, count) in &received.load.active {
                    let value = publication.connections.entry(*attempt).or_default();
                    *value = value
                        .checked_add(*count)
                        .ok_or_else(|| Error::invalid("proxy connection accounting overflow"))?;
                }

                publication.waiting = publication.waiting.saturating_add(received.load.waiting);
                true
            }
            _ => false,
        };
        if !matches {
            publication.generation = None;
            publication.bound = false;
            publication.error = Some(format!(
                "proxy {} has not acknowledged the current route; execution remains owned",
                row.node
            ));
        }
    }
    Ok(())
}

// How long ago a proxy last said what it carries. One that this leader hasn't
// heard counts from when it began to lead.
pub fn silence(commits: &Commits, workload: WorkloadId, proxy: NodeId, now: Instant) -> Duration {
    let heard = commits.loads().of(workload);
    heard
        .get(&Reporter::Proxy { node: proxy })
        .map_or_else(|| commits.led_for(now), |received| received.age(now))
}

// The proxies whose connections the workers take. A silent one is left out, so
// that a replica can retire without it.
pub fn admitted(registry: &Registry, now: Instant) -> Result<PortProxies> {
    let commits = registry.connection.commits();
    let records: Vec<Record> = records::list(&registry.connection, LIST_PROXY_ROUTES, [])?;
    let mut admitted = PortProxies::new();
    for record in records.into_iter().filter(|record| !record.closed) {
        if silence(&commits, record.workload, record.node, now) >= SILENCE_TTL {
            continue;
        }

        for port in record.ports {
            admitted
                .entry((record.workload, port.guest_port))
                .or_default()
                .insert(record.node);
        }
    }
    Ok(admitted)
}

// The proxies that may still accept connections for the service.
pub fn serving(
    root: &StateRoot,
    store: &ControllerStore,
    workload: WorkloadId,
) -> Result<Vec<NodeId>> {
    let Some(registry) = Registry::load_if_initialized(root, store)? else {
        return Ok(Vec::new());
    };
    Ok(proxies(&registry, workload)?
        .into_iter()
        .filter(|record| !record.closed)
        .map(|record| record.node)
        .collect())
}

pub fn stopped(root: &StateRoot, store: &ControllerStore, workload: WorkloadId) -> Result<bool> {
    let Some(registry) = Registry::load_if_initialized(root, store)? else {
        return Ok(true);
    };
    Ok(proxies(&registry, workload)?.iter().all(|r| r.closed))
}

pub fn poll_routes(worker: Worker<'_>, request: RoutePoll) -> Result<RouteAssignment> {
    let Worker {
        root,
        registry,
        store,
        peer,
        epoch,
        now,
    } = worker;
    let commits = registry.connection.commits();
    let tx = registry.connection.write()?;
    let member = registry::authorize(&tx, peer, now.wall, Role::Proxy)?;
    if records::exists(&tx, PROXY_RELAY_EXISTS, [member.node])? {
        return Err(Error::conflict(
            "attachment relay identity cannot become a service proxy; enroll another identity",
        ));
    }

    validate(&request, epoch)?;
    let (workload, revision) = published_service(store, &request)?;
    if registry::check_epoch(&tx, epoch).is_err() {
        return Err(Error::conflict(
            "proxy request belongs to a superseded controller",
        ));
    }

    let previous = load(&tx, member.node)?;
    match &previous {
        Some(previous) => check_successor(previous, &workload, &request)?,
        None => check_first(&tx, &workload, &request)?,
    }

    let stop = matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed);
    let route = current_route(root, workload.id, stop)?;
    let workers = workers(root, store, workload.id, &route, &request.ports)?;
    let (serving, load) = match request.observation {
        Observation::Serving {
            epoch: seen,
            route,
            admission,
            waiting,
            connections,
        } => {
            let load = Load {
                route: route.generation,
                admission,
                waiting,
                active: connections,
            };
            let current = seen == epoch && request.last_controller_epoch == epoch.get();
            (current.then_some(route), load)
        }
        Observation::Pending => (None, Load::default()),
    };
    let order = Order {
        run: request.agent.generation.get(),
        sequence: request.sequence.get(),
    };
    // The workers take no connection from one that was closed or silent.
    let heard_at = Instant::now();
    let shut_out = previous.is_none_or(|previous| previous.closed)
        || silence(&commits, workload.id, member.node, heard_at) >= SILENCE_TTL;
    let reporter = Reporter::Proxy { node: member.node };
    if !commits
        .loads()
        .record(workload.id, reporter, order, load, heard_at)
    {
        return Err(Error::conflict(
            "a later poll of this proxy overtook this one",
        ));
    }

    let record = Record {
        node: member.node,
        workload: workload.id,
        ports: request.ports,
        agent: request.agent,
        epoch,
        serving,
        closed: false,
    };
    records::execute(
        &tx,
        PUT_PROXY_ROUTE,
        params![member.node, workload.id, records::encode(&record)?],
    )?;
    let controllers = controllers(&tx)?;
    tx.commit()?;
    if shut_out {
        commits.routes_changed();
    }

    Ok(RouteAssignment {
        version: versions::CLUSTER_PROTOCOL,
        cluster: member.cluster,
        node: member.node,
        epoch,
        workload: workload.id,
        route,
        tcp: revision.spec.tcp,
        admission: PublisherState::new(root, workload.id).admission()?,
        stop,
        workers,
        controllers,
    })
}

fn validate(request: &RoutePoll, epoch: NonZeroU64) -> Result<()> {
    PublishedPort::validate_all(&request.ports)?;
    if request.version != versions::CLUSTER_PROTOCOL
        || request.ports.is_empty()
        || request.last_controller_epoch > epoch.get()
        || !generation_fits(request.agent)
        || request.service.is_empty()
        || request.service.len() > MAX_SERVICE_BYTES
    {
        return Err(Error::invalid(
            "invalid proxy version, bindings, or controller epoch",
        ));
    }

    if let Observation::Serving {
        route, connections, ..
    } = &request.observation
        && (!route.valid() || connections.len() > MAX_OWNED_REPLICAS)
    {
        return Err(Error::invalid("invalid proxy route observation"));
    }
    Ok(())
}

fn published_service(store: &ControllerStore, request: &RoutePoll) -> Result<(Workload, Revision)> {
    let workload = store.find_workload(&request.service)?;
    let revision = store.find_workload_revision(workload.revision)?;
    if revision.spec.kind != Kind::Service
        || !workload.managed_publications()
        || request.ports.iter().any(|p| {
            !revision
                .spec
                .launch
                .published_ports
                .iter()
                .any(|declared| declared.guest_port == p.guest_port)
        })
    {
        return Err(Error::denied(
            "proxy requires a published cluster service and declared guest ports",
        ));
    }
    Ok((workload, revision))
}

fn check_successor(previous: &Record, workload: &Workload, request: &RoutePoll) -> Result<()> {
    if previous.workload != workload.id || previous.ports != request.ports {
        return Err(Error::conflict(
            "proxy assignment is immutable; enroll another proxy identity for different bindings",
        ));
    }

    if poll::newer_agent(previous.agent, request.agent, "proxy")? {
        return poll::first_sequence(request.sequence, "proxy");
    }

    if previous.closed {
        return Err(Error::conflict(
            "proxy agent has already released its listeners",
        ));
    }
    Ok(())
}

fn check_first(
    tx: &rusqlite::Transaction<'_>,
    workload: &Workload,
    request: &RoutePoll,
) -> Result<()> {
    if matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed) {
        return Err(Error::conflict(
            "cannot publish a deleting or removed service",
        ));
    }

    ensure_capacity(
        tx,
        COUNT_PROXY_ROUTES,
        [],
        MAX_PROXY_ROUTES,
        "proxy publication ownership is at capacity",
    )?;
    poll::first_sequence(request.sequence, "proxy")
}

fn current_route(root: &StateRoot, workload: WorkloadId, stop: bool) -> Result<Route> {
    let route = if stop {
        Route {
            version: versions::STATE_RECORD,
            generation: 0,
            targets: Vec::new(),
            split: None,
        }
    } else {
        load_route(&root.publisher(workload).route())?
    };
    if !route.valid() {
        return Err(Error::internal(
            "service route-set publication is not ready",
        ));
    }
    Ok(route)
}

fn workers(
    root: &StateRoot,
    store: &ControllerStore,
    workload: WorkloadId,
    route: &Route,
    ports: &[PublishedPort],
) -> Result<BTreeMap<AttemptId, WorkerAddress>> {
    let mut known = ingress::load_workers(root, workload)?;
    route
        .targets
        .iter()
        .map(|target| {
            let instance = store.find_instance(target.instance)?;
            let published = &instance.spec.published_ports;
            let address = known
                .remove(&target.attempt)
                .filter(|address| {
                    address.node == instance.worker
                        && instance.attempt == target.attempt
                        && instance.publisher == Some(workload)
                        && ports.iter().all(|port| {
                            published
                                .iter()
                                .any(|own| own.guest_port == port.guest_port)
                        })
                })
                .ok_or_else(|| {
                    Error::internal(
                        "proxy target does not identify an owned remote service attempt",
                    )
                })?;
            if address.ingress.destination().is_none() {
                return Err(Error::unsupported(
                    "a worker that runs the service serves ingress only to its own host",
                ));
            }
            Ok((target.attempt, address))
        })
        .collect()
}

// What a proxy that gave up its listeners leaves behind in this leader's memory
// and in the workers' tables.
fn forget(commits: &Commits, workload: WorkloadId, node: NodeId) {
    commits.loads().forget(workload, Reporter::Proxy { node });
    commits.routes_changed();
}

pub fn close(
    registry: &mut Registry,
    peer: &PeerDigest,
    request: Close,
    now: UnixMillis,
) -> Result<Released> {
    // Revocation can remove authority but must not prevent proof of listener release.
    let certificate: Certificate = records::get(
        &registry.connection,
        PROXY_CERTIFICATE_BY_HASH,
        params![peer, now],
    )?
    .ok_or_else(|| Error::denied("proxy closing identity is unknown or expired"))?;
    if certificate.member.role != Role::Proxy {
        return Err(Error::invalid("closing certificate role differs"));
    }

    if request.version != versions::CLUSTER_PROTOCOL || !generation_fits(request.agent) {
        return Err(Error::invalid("unsupported proxy close version"));
    }

    let node = certificate.member.node;
    let commits = registry.connection.commits();
    let tx = registry.connection.write()?;
    let released = if let Some(mut record) = load(&tx, node)? {
        if request.workload.is_some_and(|id| record.workload != id) {
            return Err(Error::conflict("proxy close belongs to another assignment"));
        }

        let newer = request.agent.generation > record.agent.generation;
        if !newer && record.agent != request.agent {
            if record.closed {
                return Ok(Released {});
            }
            return Err(Error::conflict(
                "proxy close belongs to another assignment or agent",
            ));
        }

        if newer {
            record.agent = request.agent;
        }

        record.closed = true;
        save(&tx, node, &record)?;
        Some(record.workload)
    } else {
        None
    };

    tx.commit()?;
    if let Some(workload) = released {
        forget(&commits, workload, node);
    }

    Ok(Released {})
}
