mod runtime;

use std::{collections::BTreeMap, num::NonZeroU64};

use capsid_identity::{MemberInfo, PeerDigest};
use capsid_model::{AgentTag, NodeId, cluster::Role, time::UnixMillis, versions};
use capsid_store::node::{Capability, Ingress, NodeAddress};
pub use capsid_cluster_protocol::RelayConnectivity;
pub use runtime::{RelayStatus, serve, status};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};

use capsid_cluster_protocol::digest;
use crate::cluster::registry::{self, Registry, authorize, authorize_peer};
use capsid_error::{Error, Result};

const LEASE_MS: u64 = 4000;

const MAX_RELAYS: u32 = 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RelayPoll {
    pub(crate) version: u32,
    pub(crate) agent: AgentTag,
    pub(crate) sequence: NonZeroU64,
    pub(crate) last_controller_epoch: u64,
    pub(crate) destination: NodeAddress,
    pub(crate) workers: BTreeMap<NodeId, Ingress>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Snapshot {
    pub(crate) version: u32,
    pub(crate) node: NodeId,
    pub(crate) epoch: NonZeroU64,
    pub(crate) workers: BTreeMap<NodeId, Ingress>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    node: NodeId,
    request: RelayPoll,
    sha: String,
    peer: PeerDigest,
    epoch: NonZeroU64,
    seen: u64,
}

#[derive(Serialize, Deserialize)]
pub struct Inspection {
    pub(crate) node: NodeId,

    pub(crate) agent: AgentTag,

    pub(crate) destination: NodeAddress,

    pub(crate) epoch: NonZeroU64,

    pub(crate) online: bool,

    pub(crate) acknowledged_workers: usize,
}

#[derive(Clone)]
pub(crate) struct Plan {
    pub(crate) proxy: NodeId,
    pub(crate) agent: AgentTag,
    pub(crate) peer: PeerDigest,
    pub(crate) destination: NodeAddress,
    pub(crate) worker: NodeId,
    pub(crate) epoch: NonZeroU64,
}

fn records(connection: &rusqlite::Connection) -> Result<Vec<Record>> {
    let mut query = connection.prepare("SELECT record FROM proxy_relays ORDER BY node")?;
    query
        .query_map([], |r| r.get::<_, String>(0))?
        .map(|row| Ok(serde_json::from_str(&row?)?))
        .collect()
}

fn current(connection: &rusqlite::Connection) -> Result<NonZeroU64> {
    registry::accepted_epoch(connection)
}

fn authorize_proxy(
    connection: &rusqlite::Connection,
    peer: &PeerDigest,
    now: UnixMillis,
) -> Result<MemberInfo> {
    authorize(connection, peer, now, Role::Proxy)
}

fn fresh(record: &Record, epoch: NonZeroU64, millis: u64) -> bool {
    record.epoch == epoch
        && record.request.last_controller_epoch == epoch.get()
        && record.seen <= millis
        && millis - record.seen < LEASE_MS
}

pub(crate) fn execute(
    registry: &mut Registry,
    peer: &PeerDigest,
    epoch: NonZeroU64,
    request: RelayPoll,
    now: UnixMillis,
) -> Result<Snapshot> {
    validate(&request, epoch)?;
    let tx = registry.connection.write()?;
    let member = authorize_proxy(&tx, peer, now)?;
    if let NodeAddress::Libp2p {
        peer: transport_peer,
    } = request.destination
    {
        let binding = authorize_peer(&tx, registry.identity.info.id, transport_peer, peer, now)?;
        if binding.node != member.node || binding.role != Role::Proxy {
            return Err(Error::conflict(
                "relay peer destination belongs to another node",
            ));
        }
    }

    if current(&tx)? != epoch {
        return Err(Error::conflict(
            "relay request belongs to a superseded controller",
        ));
    }

    let service: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM proxy_routes WHERE node=?1)",
        [member.node.to_string()],
        |r| r.get(0),
    )?;
    if service {
        return Err(Error::conflict(
            "service proxy identity cannot become an attachment relay; enroll a separate identity",
        ));
    }

    let previous: Option<String> = tx
        .query_row(
            "SELECT record FROM proxy_relays WHERE node=?1",
            [member.node.to_string()],
            |r| r.get(0),
        )
        .optional()?;
    let sha = digest(&serde_json::to_vec(&request)?);
    match previous {
        Some(previous) => check_successor(&serde_json::from_str(&previous)?, &request, &sha)?,
        None => check_first(&tx, &request)?,
    }

    let record = Record {
        node: member.node,
        request,
        sha,
        peer: peer.to_owned(),
        epoch,
        seen: capsid_host::boot_time()?.ms,
    };
    tx.execute(
        "INSERT INTO proxy_relays VALUES(?1,?2) ON CONFLICT(node) DO UPDATE SET
        record=excluded.record",
        params![member.node.to_string(), serde_json::to_string(&record)?],
    )?;
    tx.commit()?;
    let workers = direct_workers(registry, epoch)?;
    Ok(Snapshot {
        version: versions::CLUSTER_PROTOCOL,
        node: member.node,
        epoch,
        workers,
    })
}

fn available(ingress: &Ingress) -> bool {
    ingress.available()
        && ingress.version() == versions::CLUSTER_PROTOCOL
        && ingress.validate().is_ok()
}

fn validate(request: &RelayPoll, epoch: NonZeroU64) -> Result<()> {
    if request.version != versions::CLUSTER_PROTOCOL
        || request.destination.validate().is_err()
        || request.last_controller_epoch > epoch.get()
        || request.agent.generation.get() > i64::MAX as u64
        || request.workers.len() > MAX_RELAYS as usize
        || !request.workers.values().all(available)
    {
        return Err(Error::invalid(
            "invalid relay version, endpoint, generation, or epoch",
        ));
    }
    Ok(())
}

fn check_successor(previous: &Record, request: &RelayPoll, sha: &str) -> Result<()> {
    let before = &previous.request;
    if before.destination != request.destination
        && !(matches!(
            (before.destination, request.destination),
            (NodeAddress::Libp2p { .. }, NodeAddress::Libp2p { .. })
        ) && request.agent.generation > before.agent.generation)
    {
        return Err(Error::conflict(
            "relay address is immutable; enroll another relay identity",
        ));
    }

    if request.agent.generation < before.agent.generation
        || request.agent.generation == before.agent.generation && request.agent != before.agent
    {
        return Err(Error::conflict("relay process incarnation is superseded"));
    }

    if request.agent != before.agent {
        if request.sequence.get() != 1 {
            return Err(Error::conflict(
                "new relay actor must start at sequence one",
            ));
        }
        return Ok(());
    }

    if request.sequence == before.sequence {
        if sha != previous.sha {
            return Err(Error::conflict("relay retry changed its contents"));
        }
    } else if request.sequence.get() != before.sequence.get().saturating_add(1) {
        return Err(Error::conflict("relay sequence is not consecutive"));
    }
    Ok(())
}

fn check_first(tx: &rusqlite::Transaction<'_>, request: &RelayPoll) -> Result<()> {
    let count: u32 = tx.query_row("SELECT count(*) FROM proxy_relays", [], |r| r.get(0))?;
    if count >= MAX_RELAYS || request.sequence.get() != 1 {
        return Err(Error::conflict(
            "relay capacity or initial sequence is invalid",
        ));
    }
    Ok(())
}

fn direct_workers(registry: &Registry, epoch: NonZeroU64) -> Result<BTreeMap<NodeId, Ingress>> {
    Ok(registry
        .nodes(epoch, capsid_host::boot_time()?.ms)?
        .into_iter()
        .filter_map(|node| {
            if !node.serves(&[Capability::DirectAttachments]) {
                return None;
            }

            let ingress = node.report?.ingress?;
            available(&ingress).then_some((node.id, ingress))
        })
        .collect())
}

pub(crate) fn inspect(registry: &Registry) -> Result<Vec<Inspection>> {
    let epoch = current(&registry.connection)?;
    let millis = capsid_host::boot_time()?.ms;
    let now = UnixMillis::now();
    records(&registry.connection)?
        .into_iter()
        .map(|r| {
            let online = fresh(&r, epoch, millis)
                && authorize_proxy(&registry.connection, &r.peer, now).is_ok();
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

pub(crate) fn select(registry: &Registry, worker: NodeId) -> Result<Option<Plan>> {
    let rows = records(&registry.connection)?;
    if rows.is_empty() {
        return Ok(None);
    }

    let epoch = current(&registry.connection)?;
    let millis = capsid_host::boot_time()?.ms;
    let now = UnixMillis::now();
    let worker_endpoint = registry.nodes(epoch, millis)?.into_iter().find_map(|node| {
        if node.id != worker || !node.serves(&[Capability::DirectAttachments]) {
            return None;
        }

        let ingress = node.report?.ingress?;
        (ingress.available()
            && ingress.version() == versions::CLUSTER_PROTOCOL
            && ingress.validate().is_ok())
        .then_some(ingress)
    });
    let capable = worker_endpoint.is_some();
    if !capable {
        return Err(Error::busy(
            "proxy attachment requires an online worker with current attachment and ingress capabilities",
        ));
    }

    for r in rows {
        if fresh(&r, epoch, millis)
            && r.request.workers.get(&worker).copied() == worker_endpoint
            && authorize_proxy(&registry.connection, &r.peer, now).is_ok()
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
    Err(Error::busy(
        "configured attachment relays are unavailable; payload was not routed through the controller",
    ))
}

pub(crate) fn check(connection: &rusqlite::Connection, plan: &Plan) -> Result<()> {
    authorize_proxy(connection, &plan.peer, UnixMillis::now())?;
    if current(connection)? != plan.epoch {
        return Err(Error::conflict("attachment controller incarnation changed"));
    }

    let row: String = connection.query_row(
        "SELECT record FROM proxy_relays WHERE node=?1",
        [plan.proxy.to_string()],
        |r| r.get(0),
    )?;
    let row: Record = serde_json::from_str(&row)?;
    if row.request.agent != plan.agent
        || row.request.destination != plan.destination
        || !fresh(&row, plan.epoch, capsid_host::boot_time()?.ms)
    {
        return Err(Error::conflict(
            "attachment relay incarnation is superseded or unavailable",
        ));
    }
    Ok(())
}

pub(crate) fn peer_actor(
    connection: &rusqlite::Connection,
    node: NodeId,
    peer: capsid_p2p::PeerId,
) -> Result<AgentTag> {
    let record: Option<String> = connection
        .query_row(
            "SELECT record FROM proxy_relays WHERE node=?1",
            [node.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    let record = record.ok_or_else(|| Error::busy("proxy has no active peer ingress"))?;
    let record: Record = serde_json::from_str(&record)?;
    if record.node != node
        || record.request.destination != (NodeAddress::Libp2p { peer })
        || !fresh(&record, current(connection)?, capsid_host::boot_time()?.ms)
        || authorize_proxy(connection, &record.peer, UnixMillis::now())?.node != node
    {
        return Err(Error::busy(
            "proxy peer destination or process lease is unavailable",
        ));
    }
    Ok(record.request.agent)
}

#[cfg(test)]
mod tests;
