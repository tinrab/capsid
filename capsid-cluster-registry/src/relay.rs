use std::{collections::BTreeMap, num::NonZeroU64};

use capsid_cluster_protocol::relay::{MAX_RELAY_WORKERS, Plan, RelayPoll, Snapshot};
use capsid_error::{Error, Result};
use capsid_identity::PeerDigest;
use capsid_model::{AgentTag, NodeId, cluster::Role, time::UnixMillis, versions};
use capsid_p2p::PeerId;
use capsid_placement::node::{Capability, Ingress, NodeAddress};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::{
    Registry, accepted_epoch, authorize, authorize_peer, ensure_capacity,
    poll::{self, generation_fits},
};

const LEASE_MS: u64 = 4000;

const MAX_RELAYS: u32 = 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    node: NodeId,

    request: RelayPoll,

    sha: ContentDigest,

    peer: PeerDigest,

    epoch: NonZeroU64,

    seen_ms: u64,
}

#[derive(Serialize, Deserialize)]
pub struct Inspection {
    pub node: NodeId,

    pub agent: AgentTag,

    pub destination: NodeAddress,

    pub epoch: NonZeroU64,

    pub online: bool,

    pub acknowledged_workers: usize,
}

fn records(connection: &Connection) -> Result<Vec<Record>> {
    let mut query = connection.prepare("SELECT record FROM proxy_relays ORDER BY node")?;
    query
        .query_map([], |r| r.get::<_, String>(0))?
        .map(|row| Ok(serde_json::from_str(&row?)?))
        .collect()
}

fn load_relay(connection: &Connection, node: NodeId) -> Result<Option<Record>> {
    let record: Option<String> = connection
        .query_row(
            "SELECT record FROM proxy_relays WHERE node=?1",
            [node],
            |r| r.get(0),
        )
        .optional()?;
    Ok(record
        .map(|record| serde_json::from_str(&record))
        .transpose()?)
}

fn fresh(record: &Record, epoch: NonZeroU64, millis: u64) -> bool {
    record.epoch == epoch
        && record.request.last_controller_epoch == epoch.get()
        && record.seen_ms <= millis
        && millis - record.seen_ms < LEASE_MS
}

pub fn poll_relay(
    registry: &mut Registry,
    peer: &PeerDigest,
    epoch: NonZeroU64,
    request: RelayPoll,
    now: UnixMillis,
) -> Result<Snapshot> {
    validate(&request, epoch)?;
    let tx = registry.connection.write()?;
    let member = authorize(&tx, peer, now, Role::Proxy)?;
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

    if accepted_epoch(&tx)? != epoch {
        return Err(Error::conflict(
            "relay request belongs to a superseded controller",
        ));
    }

    let service: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM proxy_routes WHERE node=?1)",
        [member.node],
        |r| r.get(0),
    )?;
    if service {
        return Err(Error::conflict(
            "service proxy identity cannot become an attachment relay; enroll a separate identity",
        ));
    }

    let sha = ContentDigest::of(&serde_json::to_vec(&request)?);
    match load_relay(&tx, member.node)? {
        Some(previous) => check_successor(&previous, &request, &sha)?,
        None => check_first(&tx, &request)?,
    }

    let record = Record {
        node: member.node,
        request,
        sha,
        peer: peer.to_owned(),
        epoch,
        seen_ms: capsid_host::boot_time()?.ms,
    };
    tx.execute(
        "INSERT INTO proxy_relays VALUES(?1,?2) ON CONFLICT(node) DO UPDATE SET
        record=excluded.record",
        params![member.node, serde_json::to_string(&record)?],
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
        || !generation_fits(request.agent)
        || request.workers.len() > MAX_RELAY_WORKERS
        || !request.workers.values().all(available)
    {
        return Err(Error::invalid(
            "invalid relay version, endpoint, generation, or epoch",
        ));
    }
    Ok(())
}

fn check_successor(previous: &Record, request: &RelayPoll, sha: &ContentDigest) -> Result<()> {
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

    if poll::newer_agent(before.agent, request.agent, "relay")? {
        return poll::first_sequence(request.sequence, "relay");
    }

    poll::repeated(
        before.sequence,
        &previous.sha,
        request.sequence,
        sha,
        "relay",
    )?;
    Ok(())
}

fn check_first(connection: &Connection, request: &RelayPoll) -> Result<()> {
    ensure_capacity(
        connection,
        "SELECT count(*) FROM proxy_relays",
        [],
        MAX_RELAYS,
        "relay capacity is full",
    )?;
    poll::first_sequence(request.sequence, "relay")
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

pub fn inspect(registry: &Registry) -> Result<Vec<Inspection>> {
    let epoch = accepted_epoch(&registry.connection)?;
    let millis = capsid_host::boot_time()?.ms;
    let now = UnixMillis::now();
    records(&registry.connection)?
        .into_iter()
        .map(|r| {
            let online = fresh(&r, epoch, millis)
                && authorize(&registry.connection, &r.peer, now, Role::Proxy).is_ok();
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

pub fn select(registry: &Registry, worker: NodeId) -> Result<Option<Plan>> {
    let rows = records(&registry.connection)?;
    if rows.is_empty() {
        return Ok(None);
    }

    let epoch = accepted_epoch(&registry.connection)?;
    let millis = capsid_host::boot_time()?.ms;
    let now = UnixMillis::now();
    let worker_endpoint = registry.nodes(epoch, millis)?.into_iter().find_map(|node| {
        if node.id != worker || !node.serves(&[Capability::DirectAttachments]) {
            return None;
        }

        let ingress = node.report?.ingress?;
        available(&ingress).then_some(ingress)
    });
    if worker_endpoint.is_none() {
        return Err(Error::busy(
            "proxy attachment requires an online worker with current attachment and ingress capabilities",
        ));
    }

    for r in rows {
        if fresh(&r, epoch, millis)
            && r.request.workers.get(&worker).copied() == worker_endpoint
            && authorize(&registry.connection, &r.peer, now, Role::Proxy).is_ok()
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

pub fn check(connection: &Connection, plan: &Plan) -> Result<()> {
    authorize(connection, &plan.peer, UnixMillis::now(), Role::Proxy)?;
    if accepted_epoch(connection)? != plan.epoch {
        return Err(Error::conflict("attachment controller incarnation changed"));
    }

    let row = load_relay(connection, plan.proxy)?
        .ok_or_else(|| Error::conflict("attachment relay is no longer registered"))?;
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

pub fn peer_actor(connection: &Connection, node: NodeId, peer: PeerId) -> Result<AgentTag> {
    let record = load_relay(connection, node)?
        .ok_or_else(|| Error::busy("proxy has no active peer ingress"))?;
    if record.node != node
        || record.request.destination != (NodeAddress::Libp2p { peer })
        || !fresh(
            &record,
            accepted_epoch(connection)?,
            capsid_host::boot_time()?.ms,
        )
        || authorize(connection, &record.peer, UnixMillis::now(), Role::Proxy)?.node != node
    {
        return Err(Error::busy(
            "proxy peer destination or process lease is unavailable",
        ));
    }
    Ok(record.request.agent)
}
