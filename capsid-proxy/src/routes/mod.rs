pub mod fencing;

use std::{collections::BTreeMap, num::NonZeroU64};

use capsid_cluster_protocol::{Call, Route as ClusterRoute};
use capsid_cluster_registry::{
    self as registry, Registry, Worker, controllers, ensure_capacity,
    poll::{self, generation_fits},
};
use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::{Certificate, PeerDigest};
use capsid_model::{
    AgentTag, AttemptId, ClusterId, NodeId, PublishedPort, WorkloadId,
    cluster::{Endpoint, Role},
    publication::{Publication, Route},
    time::UnixMillis,
    versions,
    workload::{Kind, Lifecycle, MAX_OWNED_REPLICAS, Placement, Workload},
};
use capsid_protocol::ContentDigest;
use capsid_publication::load_route;
use capsid_store::ControllerStore;
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::ingress::{self, Configuration};

const MAX_SERVICE_BYTES: usize = 128;

const MAX_PROXY_ROUTES: u64 = 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Observation {
    Pending,
    Serving {
        epoch: NonZeroU64,
        route: Route,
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
    pub stop: bool,
    pub ingress: Vec<Configuration>,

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
    sequence: NonZeroU64,
    sha: ContentDigest,
    epoch: NonZeroU64,
    observation: Observation,
    closed: bool,
}

pub fn load(connection: &rusqlite::Connection, node: NodeId) -> Result<Option<Record>> {
    let value: Option<String> = connection
        .query_row(
            "SELECT record FROM proxy_routes WHERE node=?1",
            [node],
            |r| r.get(0),
        )
        .optional()?;
    Ok(value.map(|v| serde_json::from_str(&v)).transpose()?)
}

fn records(registry: &Registry, workload: WorkloadId) -> Result<Vec<Record>> {
    let mut statement = registry
        .connection
        .prepare("SELECT record FROM proxy_routes WHERE workload=?1")?;
    let rows = statement.query_map([workload], |r| r.get::<_, String>(0))?;
    rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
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
    let rows = records(&registry, workload)?;
    if rows.iter().all(|r| r.closed) {
        return Ok(());
    }

    let epoch = registry::controller_epoch(&registry.connection)?;
    let path = root.publisher(workload).route();
    let route = load_route(&path).ignore_not_found()?;
    for row in rows.into_iter().filter(|r| !r.closed) {
        let matches = match (&row.observation, &route) {
            (
                Observation::Serving {
                    epoch: seen,
                    route: applied,
                    connections,
                },
                Some(wanted),
            ) if seen.get() == epoch && row.epoch.get() == epoch && applied == wanted => {
                for (attempt, count) in connections {
                    let value = publication.connections.entry(*attempt).or_default();
                    *value = value
                        .checked_add(*count)
                        .ok_or_else(|| Error::invalid("proxy connection accounting overflow"))?;
                }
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

pub fn stopped(root: &StateRoot, store: &ControllerStore, workload: WorkloadId) -> Result<bool> {
    let Some(registry) = Registry::load_if_initialized(root, store)? else {
        return Ok(true);
    };
    Ok(records(&registry, workload)?.iter().all(|r| r.closed))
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
    let tx = registry.connection.write()?;
    let member = registry::authorize(&tx, peer, now.wall, Role::Proxy)?;
    let relay: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM proxy_relays WHERE node=?1)",
        [member.node],
        |r| r.get(0),
    )?;
    if relay {
        return Err(Error::conflict(
            "attachment relay identity cannot become a service proxy; enroll another identity",
        ));
    }

    validate(&request, epoch)?;
    let workload = published_service(store, &request)?;
    if registry::check_epoch(&tx, epoch).is_err() {
        return Err(Error::conflict(
            "proxy request belongs to a superseded controller",
        ));
    }

    let sha = ContentDigest::of(&serde_json::to_vec(&request)?);
    match load(&tx, member.node)? {
        Some(previous) => check_successor(&previous, &workload, &request, &sha)?,
        None => check_first(&tx, &workload, &request)?,
    }

    let stop = matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed);
    let route = current_route(root, workload.id, stop)?;
    let ingress = ingress(root, store, workload.id, &route, &request.ports)?;
    let observation = if request.last_controller_epoch == epoch.get() {
        request.observation
    } else {
        Observation::Pending
    };
    let record = Record {
        node: member.node,
        workload: workload.id,
        ports: request.ports,
        agent: request.agent,
        sequence: request.sequence,
        sha,
        epoch,
        observation,
        closed: false,
    };
    tx.execute(
        "INSERT INTO proxy_routes VALUES(?1,?2,?3) ON CONFLICT(node) DO UPDATE
        SET record=excluded.record",
        params![member.node, workload.id, serde_json::to_string(&record)?],
    )?;
    let controllers = controllers(&tx)?;
    tx.commit()?;
    Ok(RouteAssignment {
        version: versions::CLUSTER_PROTOCOL,
        cluster: member.cluster,
        node: member.node,
        epoch,
        workload: workload.id,
        route,
        stop,
        ingress,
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

fn published_service(store: &ControllerStore, request: &RoutePoll) -> Result<Workload> {
    let workload = store.find_workload(&request.service)?;
    let revision = store.find_workload_revision(workload.revision)?;
    if revision.spec.kind != Kind::Service
        || !workload.managed_publications()
        || !matches!(revision.spec.placement, Placement::Cluster(_))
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
    Ok(workload)
}

fn check_successor(
    previous: &Record,
    workload: &Workload,
    request: &RoutePoll,
    sha: &ContentDigest,
) -> Result<()> {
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

    poll::repeated(
        previous.sequence,
        &previous.sha,
        request.sequence,
        sha,
        "proxy",
    )?;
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
        "SELECT count(*) FROM proxy_routes",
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

fn ingress(
    root: &StateRoot,
    store: &ControllerStore,
    workload: WorkloadId,
    route: &Route,
    ports: &[PublishedPort],
) -> Result<Vec<Configuration>> {
    route
        .targets
        .iter()
        .map(|target| {
            let instance = store.find_instance(target.instance)?;
            let config = ingress::export(root, workload, target, ports)?;
            if instance.worker != Some(config.node)
                || instance.attempt != target.attempt
                || instance.publisher != Some(workload)
            {
                return Err(Error::internal(
                    "proxy target does not identify an owned remote service attempt",
                ));
            }
            Ok(config)
        })
        .collect()
}

pub fn close(
    registry: &mut Registry,
    peer: &PeerDigest,
    request: Close,
    now: UnixMillis,
) -> Result<Released> {
    // Revocation can remove authority but must not prevent proof of listener release.
    let record: Option<String> = registry
        .connection
        .query_row(
            "SELECT c.record FROM certificates c JOIN nodes n ON n.id=c.node WHERE
            c.hash=?1 AND c.expires>?2 AND n.role='proxy'",
            params![peer, now],
            |r| r.get(0),
        )
        .optional()?;
    let certificate: Certificate = serde_json::from_str(
        &record.ok_or_else(|| Error::denied("proxy closing identity is unknown or expired"))?,
    )?;
    if certificate.member.role != Role::Proxy {
        return Err(Error::invalid("closing certificate role differs"));
    }

    if request.version != versions::CLUSTER_PROTOCOL || !generation_fits(request.agent) {
        return Err(Error::invalid("unsupported proxy close version"));
    }

    let tx = registry.connection.write()?;
    if let Some(mut record) = load(&tx, certificate.member.node)? {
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
        tx.execute(
            "UPDATE proxy_routes SET record=?1 WHERE node=?2",
            params![serde_json::to_string(&record)?, certificate.member.node],
        )?;
    }

    tx.commit()?;
    Ok(Released {})
}
