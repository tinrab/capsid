//! Enrolled attachment relays route encrypted TLS to explicitly advertised workers.

use super::super::{
    Role, now,
    registry::{Registry, authorize_proxy},
};
use crate::{
    domain::{AgentTag, NodeId},
    host,
};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, io, num::NonZeroU64};

mod runtime;
pub use runtime::{Connectivity, Status, serve, status};

/// Attachment relay metadata protocol.
pub const VERSION: u32 = 3;
const LEASE_MS: u64 = 4000;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::cluster) struct Poll {
    pub version: u32,
    pub agent: AgentTag,
    pub sequence: NonZeroU64,
    pub last_controller_epoch: u64,
    pub destination: crate::node::Destination,
    pub workers: BTreeMap<NodeId, crate::node::Ingress>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::cluster) struct Snapshot {
    pub version: u32,
    pub node: NodeId,
    pub epoch: NonZeroU64,
    pub workers: BTreeMap<NodeId, crate::node::Ingress>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    node: NodeId,
    request: Poll,
    sha: String,
    peer: String,
    epoch: NonZeroU64,
    seen: u64,
}

/// Public retained relay assignment and its current control availability.
#[derive(Serialize, Deserialize)]
pub struct Inspection {
    /// Enrolled relay identity.
    pub node: NodeId,
    /// Current retained process incarnation.
    pub agent: AgentTag,
    /// Address returned to authorized attachment clients.
    pub destination: crate::node::Destination,
    /// Controller generation that accepted its last heartbeat.
    pub epoch: NonZeroU64,
    /// Whether the relay has a fresh authenticated heartbeat in this controller.
    pub online: bool,
    /// Worker addresses in the relay's last acknowledged route snapshot.
    pub acknowledged_workers: usize,
}
#[derive(Clone)]
pub(crate) struct Plan {
    pub proxy: NodeId,
    pub agent: AgentTag,
    pub peer: String,
    pub destination: crate::node::Destination,
    pub worker: NodeId,
    pub epoch: NonZeroU64,
}
fn conflict(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::AlreadyExists, message)
}
fn records(connection: &rusqlite::Connection) -> io::Result<Vec<Record>> {
    let mut query = connection
        .prepare("SELECT record FROM proxy_relays ORDER BY node")
        .map_err(io::Error::other)?;
    query
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(io::Error::other)?
        .map(|r| serde_json::from_str(&r.map_err(io::Error::other)?).map_err(io::Error::other))
        .collect()
}
fn current(connection: &rusqlite::Connection) -> io::Result<NonZeroU64> {
    let value: i64 = connection
        .query_row(
            "SELECT generation FROM controller_epoch WHERE id=1",
            [],
            |r| r.get(0),
        )
        .map_err(io::Error::other)?;
    NonZeroU64::new(u64::try_from(value).map_err(io::Error::other)?)
        .ok_or_else(|| io::Error::other("relay requires an active controller"))
}
fn fresh(record: &Record, epoch: NonZeroU64, millis: u64) -> bool {
    record.epoch == epoch
        && record.request.last_controller_epoch == epoch.get()
        && record.seen <= millis
        && millis - record.seen < LEASE_MS
}

pub(in crate::cluster) fn execute(
    registry: &mut Registry<'_>,
    peer: &str,
    epoch: NonZeroU64,
    body: &[u8],
) -> io::Result<Vec<u8>> {
    let request: Poll = serde_json::from_slice(body).map_err(io::Error::other)?;
    if request.version != VERSION
        || request.destination.validate().is_err()
        || request.last_controller_epoch > epoch.get()
        || request.agent.generation.get() > i64::MAX as u64
        || request.workers.len() > 1024
        || request.workers.values().any(|ingress| {
            !ingress.available()
                || ingress.version() != super::super::ingress::VERSION
                || ingress.validate().is_err()
        })
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid relay version, endpoint, generation, or epoch",
        ));
    }
    let tx = registry
        .connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(io::Error::other)?;
    let member = authorize_proxy(&tx, peer, now()?)?;
    if let crate::node::Destination::Libp2p {
        peer: transport_peer,
    } = request.destination
    {
        let binding = super::super::peers::authorize(
            &tx,
            registry.identity.info.id,
            transport_peer,
            peer,
            now()?,
        )?;
        if binding.node != member.node || binding.role != Role::Proxy {
            return Err(conflict("relay peer destination belongs to another node"));
        }
    }
    if current(&tx)? != epoch {
        return Err(conflict("relay request belongs to a superseded controller"));
    }
    let service: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM proxy_routes WHERE node=?1)",
            [member.node.to_string()],
            |r| r.get(0),
        )
        .map_err(io::Error::other)?;
    if service {
        return Err(conflict(
            "service proxy identity cannot become an attachment relay; enroll a separate identity",
        ));
    }
    let previous: Option<String> = tx
        .query_row(
            "SELECT record FROM proxy_relays WHERE node=?1",
            [member.node.to_string()],
            |r| r.get(0),
        )
        .optional()
        .map_err(io::Error::other)?;
    let sha = super::super::digest(body);
    if let Some(previous) = previous {
        let previous: Record = serde_json::from_str(&previous).map_err(io::Error::other)?;
        if previous.request.destination != request.destination
            && !(matches!(
                (previous.request.destination, request.destination),
                (
                    crate::node::Destination::Libp2p { .. },
                    crate::node::Destination::Libp2p { .. }
                )
            ) && request.agent.generation > previous.request.agent.generation)
        {
            return Err(conflict(
                "relay address is immutable; enroll another relay identity",
            ));
        }
        if request.agent.generation < previous.request.agent.generation
            || request.agent.generation == previous.request.agent.generation
                && request.agent != previous.request.agent
        {
            return Err(conflict("relay process incarnation is superseded"));
        }
        if request.agent == previous.request.agent {
            if request.sequence == previous.request.sequence {
                if sha != previous.sha {
                    return Err(conflict("relay retry changed its contents"));
                }
            } else if request.sequence.get() != previous.request.sequence.get().saturating_add(1) {
                return Err(conflict("relay sequence is not consecutive"));
            }
        } else if request.sequence.get() != 1 {
            return Err(conflict("new relay actor must start at sequence one"));
        }
    } else {
        let count: u32 = tx
            .query_row("SELECT count(*) FROM proxy_relays", [], |r| r.get(0))
            .map_err(io::Error::other)?;
        if count >= 1024 || request.sequence.get() != 1 {
            return Err(conflict("relay capacity or initial sequence is invalid"));
        }
    }
    let record = Record {
        node: member.node,
        request,
        sha,
        peer: peer.to_owned(),
        epoch,
        seen: host::boot_time()?.millis,
    };
    tx.execute("INSERT INTO proxy_relays VALUES(?1,?2) ON CONFLICT(node) DO UPDATE SET record=excluded.record", params![member.node.to_string(), serde_json::to_string(&record).map_err(io::Error::other)?]).map_err(io::Error::other)?;
    tx.commit().map_err(io::Error::other)?;
    let workers = registry
        .nodes(epoch, host::boot_time()?.millis)?
        .into_iter()
        .filter_map(|node| {
            if node.role != Role::Worker || node.availability != super::super::Availability::Online
            {
                return None;
            }
            let report = node.report?;
            if report.attachment_version != Some(super::super::attachments::DIRECT_CAPABILITY) {
                return None;
            }
            let ingress = report.ingress?;
            (ingress.available()
                && ingress.version() == super::super::ingress::VERSION
                && ingress.validate().is_ok()
                && ingress.relay().is_none_or(|relay| {
                    relay == member.node && ingress.destination() == record.request.destination
                }))
            .then_some((node.id, ingress))
        })
        .collect();
    serde_json::to_vec(&Snapshot {
        version: VERSION,
        node: member.node,
        epoch,
        workers,
    })
    .map_err(io::Error::other)
}

pub(in crate::cluster) fn inspect(registry: &Registry<'_>) -> io::Result<Vec<Inspection>> {
    let epoch = current(&registry.connection)?;
    let millis = host::boot_time()?.millis;
    records(&registry.connection)?
        .into_iter()
        .map(|r| {
            let online =
                fresh(&r, epoch, millis) && registry.authenticate_proxy(&r.peer, now()?).is_ok();
            Ok(Inspection {
                node: r.node,
                agent: r.request.agent,
                destination: r.request.destination,
                epoch: r.epoch,
                online,
                acknowledged_workers: r.request.workers.len(),
            })
        })
        .collect()
}

pub(in crate::cluster) fn select(
    registry: &Registry<'_>,
    worker: NodeId,
) -> io::Result<Option<Plan>> {
    let rows = records(&registry.connection)?;
    if rows.is_empty() {
        return Ok(None);
    }
    let epoch = current(&registry.connection)?;
    let millis = host::boot_time()?.millis;
    let worker_endpoint = registry.nodes(epoch, millis)?.into_iter().find_map(|node| {
        if node.id != worker
            || node.role != Role::Worker
            || node.availability != super::super::Availability::Online
        {
            return None;
        }
        let report = node.report?;
        if report.attachment_version != Some(super::super::attachments::DIRECT_CAPABILITY) {
            return None;
        }
        let ingress = report.ingress?;
        (ingress.available()
            && ingress.version() == super::super::ingress::VERSION
            && ingress.validate().is_ok())
        .then_some(ingress)
    });
    let capable = worker_endpoint.is_some();
    if !capable {
        return Err(io::Error::new(
            io::ErrorKind::NotConnected,
            "proxy attachment requires an online worker with current attachment and ingress capabilities",
        ));
    }
    for r in rows {
        if fresh(&r, epoch, millis)
            && r.request.workers.get(&worker).copied() == worker_endpoint
            && worker_endpoint.is_none_or(|ingress| {
                ingress.relay().is_none_or(|relay| {
                    relay == r.node && ingress.destination() == r.request.destination
                })
            })
            && registry.authenticate_proxy(&r.peer, now()?).is_ok()
        {
            return Ok(Some(Plan {
                proxy: r.node,
                agent: r.request.agent,
                peer: r.peer,
                destination: r.request.destination,
                worker,
                epoch,
            }));
        }
    }
    Err(io::Error::new(
        io::ErrorKind::NotConnected,
        "configured attachment relays are unavailable; payload was not routed through the controller",
    ))
}

pub(in crate::cluster) fn check(connection: &rusqlite::Connection, plan: &Plan) -> io::Result<()> {
    authorize_proxy(connection, &plan.peer, now()?)?;
    if current(connection)? != plan.epoch {
        return Err(conflict("attachment controller incarnation changed"));
    }
    let row: String = connection
        .query_row(
            "SELECT record FROM proxy_relays WHERE node=?1",
            [plan.proxy.to_string()],
            |r| r.get(0),
        )
        .map_err(io::Error::other)?;
    let row: Record = serde_json::from_str(&row).map_err(io::Error::other)?;
    if row.request.agent != plan.agent
        || row.request.destination != plan.destination
        || !fresh(&row, plan.epoch, host::boot_time()?.millis)
    {
        return Err(conflict(
            "attachment relay incarnation is superseded or unavailable",
        ));
    }
    Ok(())
}

pub(in crate::cluster) fn peer_actor(
    connection: &rusqlite::Connection,
    node: NodeId,
    peer: cell_p2p::PeerId,
) -> io::Result<AgentTag> {
    let record: Option<String> = connection
        .query_row(
            "SELECT record FROM proxy_relays WHERE node=?1",
            [node.to_string()],
            |row| row.get(0),
        )
        .optional()
        .map_err(io::Error::other)?;
    let record: Record = serde_json::from_str(&record.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotConnected,
            "proxy has no active peer ingress",
        )
    })?)
    .map_err(io::Error::other)?;
    if record.node != node
        || record.request.destination != (crate::node::Destination::Libp2p { peer })
        || !fresh(&record, current(connection)?, host::boot_time()?.millis)
        || authorize_proxy(connection, &record.peer, now()?)?.node != node
    {
        return Err(io::Error::new(
            io::ErrorKind::NotConnected,
            "proxy peer destination or process lease is unavailable",
        ));
    }
    Ok(record.request.agent)
}

#[cfg(test)]
mod tests;
