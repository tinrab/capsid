//! Durable remote publication ownership participates in the existing drain barrier.

use super::super::{
    Certificate, Endpoint, Identity, Role, digest, now, present, private_read,
    registry::{Registry, controllers},
};
use crate::{
    domain::{AgentTag, AttemptId, ClusterId, NodeId, WorkloadId},
    ports::PublishedPort,
    publication::wire::Route,
    store::ControllerStore,
    versions,
    workload::{Kind, Lifecycle, MAX_OWNED_REPLICAS, Placement, Publication},
};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, io, num::NonZeroU64, path::Path};

pub(crate) mod fencing;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Observation {
    Pending,
    Serving {
        epoch: NonZeroU64,
        route: Route,
        connections: BTreeMap<AttemptId, u32>,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Poll {
    pub version: u32,
    pub agent: AgentTag,
    pub sequence: NonZeroU64,
    pub last_controller_epoch: u64,
    pub service: String,
    pub ports: Vec<PublishedPort>,
    pub observation: Observation,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Close {
    pub version: u32,
    pub agent: AgentTag,
    pub workload: Option<WorkloadId>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Snapshot {
    pub version: u32,
    pub cluster: ClusterId,
    pub node: NodeId,
    pub epoch: NonZeroU64,
    pub workload: WorkloadId,
    pub route: Route,
    pub stop: bool,
    pub ingress: Vec<super::super::ingress::Configuration>,
    /// Every controller's endpoint, as in a worker's heartbeat acknowledgement.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub controllers: Vec<Endpoint>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    node: NodeId,
    workload: WorkloadId,
    ports: Vec<PublishedPort>,
    agent: AgentTag,
    sequence: NonZeroU64,
    sha: String,
    epoch: NonZeroU64,
    observation: Observation,
    closed: bool,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
fn conflict(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::AlreadyExists, message)
}
fn load(connection: &rusqlite::Connection, node: NodeId) -> io::Result<Option<Record>> {
    let value: Option<String> = connection
        .query_row(
            "SELECT record FROM proxy_routes WHERE node=?1",
            [node.to_string()],
            |r| r.get(0),
        )
        .optional()
        .map_err(io::Error::other)?;
    value
        .map(|v| serde_json::from_str(&v).map_err(io::Error::other))
        .transpose()
}
fn records(registry: &Registry<'_>, workload: WorkloadId) -> io::Result<Vec<Record>> {
    let mut statement = registry
        .connection
        .prepare("SELECT record FROM proxy_routes WHERE workload=?1")
        .map_err(io::Error::other)?;
    let rows = statement
        .query_map([workload.to_string()], |r| r.get::<_, String>(0))
        .map_err(io::Error::other)?;
    rows.map(|r| serde_json::from_str(&r.map_err(io::Error::other)?).map_err(io::Error::other))
        .collect()
}
fn open(root: &Path) -> io::Result<Option<Identity>> {
    if !present(&root.join("cluster/identity.json"))? {
        return Ok(None);
    }
    private_read(&root.join("cluster/identity.json")).map(Some)
}

pub(crate) fn merge(
    root: &Path,
    workload: WorkloadId,
    publication: &mut Publication,
) -> io::Result<()> {
    let Some(identity) = open(root)? else {
        return Ok(());
    };
    let registry = Registry::open(&root.join("cluster"), &identity)?;
    let rows = records(&registry, workload)?;
    if rows.iter().all(|r| r.closed) {
        return Ok(());
    }
    let epoch: i64 = registry
        .connection
        .query_row(
            "SELECT generation FROM controller_epoch WHERE id=1",
            [],
            |r| r.get(0),
        )
        .map_err(io::Error::other)?;
    let path = root
        .join("publishers")
        .join(workload.to_string())
        .join("route.json");
    let route = match Route::read(&path) {
        Ok(route) => Some(route),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    for row in rows.into_iter().filter(|r| !r.closed) {
        let matches = match (&row.observation, &route) {
            (
                Observation::Serving {
                    epoch: seen,
                    route: applied,
                    connections,
                },
                Some(wanted),
            ) if i64::try_from(seen.get()).ok() == Some(epoch)
                && i64::try_from(row.epoch.get()).ok() == Some(epoch)
                && applied == wanted =>
            {
                for (attempt, count) in connections {
                    let value = publication.connections.entry(*attempt).or_default();
                    *value = value
                        .checked_add(*count)
                        .ok_or_else(|| invalid("proxy connection accounting overflow"))?;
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

pub(crate) fn stopped(root: &Path, workload: WorkloadId) -> io::Result<bool> {
    let Some(identity) = open(root)? else {
        return Ok(true);
    };
    let registry = Registry::open(&root.join("cluster"), &identity)?;
    Ok(records(&registry, workload)?.iter().all(|r| r.closed))
}

pub(in crate::cluster) fn execute(
    root: &Path,
    store: &ControllerStore,
    registry: &mut Registry<'_>,
    peer: &str,
    epoch: NonZeroU64,
    body: &[u8],
    closing: bool,
) -> io::Result<Vec<u8>> {
    if closing {
        return close(registry, peer, body);
    }
    let tx = registry
        .connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(io::Error::other)?;
    let member = super::super::registry::authorize_proxy(&tx, peer, now()?)?;
    let relay: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM proxy_relays WHERE node=?1)",
            [member.node.to_string()],
            |r| r.get(0),
        )
        .map_err(io::Error::other)?;
    if relay {
        return Err(conflict(
            "attachment relay identity cannot become a service proxy; enroll another identity",
        ));
    }
    let request: Poll =
        serde_json::from_slice(body).map_err(|_| invalid("invalid proxy route poll"))?;
    crate::ports::validate(&request.ports)?;
    if request.version != versions::CLUSTER
        || request.ports.is_empty()
        || request.last_controller_epoch > epoch.get()
        || request.agent.generation.get() > i64::MAX as u64
        || request.service.is_empty()
        || request.service.len() > 128
    {
        return Err(invalid(
            "invalid proxy version, bindings, or controller epoch",
        ));
    }
    if let Observation::Serving {
        route, connections, ..
    } = &request.observation
        && (!route.valid() || connections.len() > MAX_OWNED_REPLICAS)
    {
        return Err(invalid("invalid proxy route observation"));
    }
    let workload = store.workload(&request.service).map_err(io::Error::other)?;
    let revision = store
        .workload_revision(workload.revision)
        .map_err(io::Error::other)?;
    if revision.spec.kind != Kind::Service
        || !workload.managed_publications()
        || !matches!(revision.spec.placement, Placement::Cluster { .. })
        || request.ports.iter().any(|p| {
            !revision
                .spec
                .publish
                .iter()
                .any(|declared| declared.guest_port == p.guest_port)
        })
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "proxy requires a published cluster service and declared guest ports",
        ));
    }
    let current: i64 = tx
        .query_row(
            "SELECT generation FROM controller_epoch WHERE id=1",
            [],
            |r| r.get(0),
        )
        .map_err(io::Error::other)?;
    if i64::try_from(epoch.get()).ok() != Some(current) {
        return Err(conflict("proxy request belongs to a superseded controller"));
    }
    let previous = load(&tx, member.node)?;
    let sha = digest(body);
    if let Some(previous) = &previous {
        if previous.workload != workload.id || previous.ports != request.ports {
            return Err(conflict(
                "proxy assignment is immutable; enroll another proxy identity for different bindings",
            ));
        }
        if request.agent.generation < previous.agent.generation
            || request.agent.generation == previous.agent.generation
                && request.agent != previous.agent
        {
            return Err(conflict("proxy agent is superseded"));
        }
        if request.agent == previous.agent {
            if previous.closed {
                return Err(conflict("proxy agent has already released its listeners"));
            }
            if request.sequence == previous.sequence {
                if sha != previous.sha {
                    return Err(conflict("proxy poll retry changed its contents"));
                }
            } else if request.sequence.get() != previous.sequence.get().saturating_add(1) {
                return Err(conflict("proxy poll sequence is not consecutive"));
            }
        } else if request.sequence.get() != 1 {
            return Err(conflict("new proxy agent must begin at sequence one"));
        }
    } else {
        if matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed) {
            return Err(conflict("cannot publish a deleting or removed service"));
        }
        let count: u32 = tx
            .query_row("SELECT count(*) FROM proxy_routes", [], |r| r.get(0))
            .map_err(io::Error::other)?;
        if count >= 1024 {
            return Err(io::Error::other(
                "proxy publication ownership is at capacity",
            ));
        }
        if request.sequence.get() != 1 {
            return Err(conflict("new proxy agent must begin at sequence one"));
        }
    }
    let stop = matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed);
    let route = if stop {
        Route {
            version: versions::CLUSTER,
            generation: 0,
            targets: Vec::new(),
        }
    } else {
        Route::read(
            &root
                .join("publishers")
                .join(workload.id.to_string())
                .join("route.json"),
        )?
    };
    if !route.valid() || route.version != versions::CLUSTER {
        return Err(io::Error::other(
            "service route-set publication is not ready",
        ));
    }
    let mut ingress = Vec::new();
    for target in &route.targets {
        let instance = store
            .get(&target.instance.to_string())
            .map_err(io::Error::other)?;
        let config = super::super::ingress::export(root, workload.id, target, &request.ports)?;
        if instance.worker != Some(config.node)
            || instance.attempt != target.attempt
            || instance.publisher != Some(workload.id)
        {
            return Err(io::Error::other(
                "proxy target does not identify an owned remote service attempt",
            ));
        }
        ingress.push(config);
    }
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
        params![
            member.node.to_string(),
            workload.id.to_string(),
            serde_json::to_string(&record).map_err(io::Error::other)?
        ],
    )
    .map_err(io::Error::other)?;
    let controllers = controllers(&tx)?;
    tx.commit().map_err(io::Error::other)?;
    serde_json::to_vec(&Snapshot {
        version: versions::CLUSTER,
        cluster: member.cluster,
        node: member.node,
        epoch,
        workload: workload.id,
        route,
        stop,
        ingress,
        controllers,
    })
    .map_err(io::Error::other)
}

fn close(registry: &mut Registry<'_>, peer: &str, body: &[u8]) -> io::Result<Vec<u8>> {
    // Revocation can remove authority but must not prevent proof of listener release.
    let record: Option<String> = registry
        .connection
        .query_row(
            "SELECT c.record FROM certificates c JOIN nodes n ON n.id=c.node WHERE
            c.hash=?1 AND c.expires>?2 AND n.role='proxy'",
            params![peer, now()?],
            |r| r.get(0),
        )
        .optional()
        .map_err(io::Error::other)?;
    let certificate: Certificate = serde_json::from_str(&record.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "proxy closing identity is unknown or expired",
        )
    })?)
    .map_err(io::Error::other)?;
    if certificate.member.role != Role::Proxy {
        return Err(invalid("closing certificate role differs"));
    }
    let request: Close =
        serde_json::from_slice(body).map_err(|_| invalid("invalid proxy close request"))?;
    if request.version != versions::CLUSTER || request.agent.generation.get() > i64::MAX as u64 {
        return Err(invalid("unsupported proxy close version"));
    }
    let tx = registry
        .connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(io::Error::other)?;
    if let Some(mut record) = load(&tx, certificate.member.node)? {
        if request.workload.is_some_and(|id| record.workload != id) {
            return Err(conflict("proxy close belongs to another assignment"));
        }
        let newer = request.agent.generation > record.agent.generation;
        if !newer && record.agent != request.agent {
            if record.closed {
                return Ok(b"{}".to_vec());
            }
            return Err(conflict(
                "proxy close belongs to another assignment or agent",
            ));
        }
        if newer {
            record.agent = request.agent;
        }
        record.closed = true;
        tx.execute(
            "UPDATE proxy_routes SET record=?1 WHERE node=?2",
            params![
                serde_json::to_string(&record).map_err(io::Error::other)?,
                certificate.member.node.to_string()
            ],
        )
        .map_err(io::Error::other)?;
    }
    tx.commit().map_err(io::Error::other)?;
    Ok(b"{}".to_vec())
}

#[cfg(test)]
mod tests;
