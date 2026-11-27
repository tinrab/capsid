use std::num::NonZeroU64;

use cell_model::{AgentTag, Category, ClusterId, NodeId, time::BootId};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use cell_model::cluster::{Endpoint, Role, WorkerSession};
use cell_model::failure::Loss;

use super::{
    digest,
    registry::{Registry, authorize, controllers},
};
use crate::{
    cluster::PeerDigest,
    error::{Error, Result},
    host,
    node::{Capability, Ingress, Report},
    versions,
};

pub(crate) const LIVE_MS: u64 = 10_000;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Connect {
    pub protocol: u32,
    pub agent: AgentTag,
    pub boot_id: BootId,
    pub last_controller_epoch: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Connected {
    pub protocol: u32,
    pub session: WorkerSession,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Heartbeat {
    pub protocol: u32,
    pub session: WorkerSession,
    pub sequence: NonZeroU64,
    pub report: Report,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Disconnect {
    pub protocol: u32,
    pub session: WorkerSession,
    pub sequence: NonZeroU64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Ack {
    pub volumes: bool,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub controllers: Vec<Endpoint>,
    pub protocol: u32,
    pub session: WorkerSession,
    pub sequence: NonZeroU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    NeverConnected,

    Online,

    Offline,

    Revoked,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Node {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss: Option<Loss>,

    #[serde(default)]
    pub draining: bool,

    pub id: NodeId,

    pub role: Role,

    pub availability: Availability,

    pub agent: Option<AgentTag>,

    pub controller_epoch: Option<NonZeroU64>,

    pub last_sequence: Option<NonZeroU64>,

    pub observation_age_ms: Option<u64>,

    pub report: Option<Report>,
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    sequence: NonZeroU64,
    sha: String,
    seen_ms: u64,
    report: Report,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Phase {
    Connected {
        last: Option<Receipt>,
    },
    Disconnected {
        sequence: NonZeroU64,
        last: Option<Receipt>,
    },
}

#[derive(Serialize, Deserialize)]
struct Stored {
    agent: AgentTag,
    boot_id: BootId,
    controller_epoch: NonZeroU64,
    phase: Phase,
}

fn execution_pending(error: Error) -> Error {
    if error.category() == Category::Conflict {
        Error::busy("worker execution session requires reconnection or a fresh heartbeat")
    } else {
        error
    }
}

fn load(connection: &Connection, node: NodeId) -> Result<Option<Stored>> {
    let record: Option<String> = connection
        .query_row(
            "SELECT record FROM worker_sessions WHERE node=?1",
            [node.to_string()],
            |r| r.get(0),
        )
        .optional()?;
    Ok(record.map(|v| serde_json::from_str(&v)).transpose()?)
}

fn save(connection: &Connection, node: NodeId, stored: &Stored) -> Result<()> {
    connection.execute(
        "INSERT INTO worker_sessions VALUES(?1,?2) ON CONFLICT(node) DO UPDATE
        SET record=excluded.record",
        params![node.to_string(), serde_json::to_string(stored)?],
    )?;
    Ok(())
}

fn check_epoch(connection: &Connection, epoch: NonZeroU64) -> Result<()> {
    let current: i64 = connection.query_row(
        "SELECT generation FROM controller_epoch WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    if current != i64::try_from(epoch.get())? {
        return Err(Error::conflict(
            "controller incarnation changed; reconnect before reporting",
        ));
    }
    Ok(())
}

fn expected_session(
    cluster: ClusterId,
    stored: &Stored,
    epoch: NonZeroU64,
    node: NodeId,
) -> WorkerSession {
    WorkerSession {
        cluster,
        node,
        agent: stored.agent,
        controller_epoch: epoch,
    }
}

fn check_session(stored: &Stored, session: WorkerSession, expected: WorkerSession) -> Result<()> {
    if session != expected || stored.controller_epoch != expected.controller_epoch {
        return Err(Error::conflict(
            "worker session is superseded or belongs to an older controller",
        ));
    }
    Ok(())
}

fn protocol(value: u32) -> Result<()> {
    if value != versions::CLUSTER_PROTOCOL {
        return Err(Error::invalid("unsupported worker session protocol"));
    }
    Ok(())
}

impl Registry<'_> {
    pub(crate) fn with_execution<T>(
        &mut self,
        peer: &PeerDigest,
        session: WorkerSession,
        epoch: NonZeroU64,
        action: impl FnOnce(&Report) -> Result<T>,
    ) -> Result<T> {
        self.with_attachment_execution(peer, session, epoch, None, action)
    }

    pub(crate) fn with_attachment_execution<T>(
        &mut self,
        peer: &PeerDigest,
        session: WorkerSession,
        epoch: NonZeroU64,
        proxy: Option<&super::proxy::relay::Plan>,
        action: impl FnOnce(&Report) -> Result<T>,
    ) -> Result<T> {
        let tx = self.connection.write()?;
        check_epoch(&tx, epoch).map_err(execution_pending)?;
        let member = authorize(&tx, peer, super::now()?)?;
        if session.node != member.node {
            return Err(Error::denied(
                "worker execution session belongs to another node",
            ));
        }

        if let Some(proxy) = proxy {
            super::proxy::relay::check(&tx, proxy)?;
        }

        let stored = load(&tx, member.node)?
            .ok_or_else(|| Error::busy("worker execution session is not connected"))?;
        check_session(&stored, session, expected_session(self.identity.info.id, &stored, epoch, member.node)).map_err(execution_pending)?;
        let Phase::Connected { last: Some(last) } = &stored.phase else {
            return Err(Error::busy(
                "worker must publish a fresh heartbeat before execution requests",
            ));
        };
        let fresh = host::boot_time()?
            .ms
            .checked_sub(last.seen_ms)
            .is_some_and(|age| age < LIVE_MS);
        if !fresh {
            return Err(Error::busy(
                "worker must publish a fresh heartbeat before execution requests",
            ));
        }

        let result = action(&last.report)?;
        tx.commit()?;
        Ok(result)
    }

    pub(crate) fn next_controller_epoch(&mut self) -> Result<NonZeroU64> {
        let tx = self.connection.write()?;
        let previous: i64 = tx.query_row(
            "SELECT generation FROM controller_epoch WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        let epoch = previous
            .checked_add(1)
            .and_then(|v| u64::try_from(v).ok())
            .and_then(NonZeroU64::new)
            .ok_or_else(|| Error::internal("controller incarnation counter exhausted"))?;
        tx.execute(
            "UPDATE controller_epoch SET generation=?1 WHERE id=1",
            [i64::try_from(epoch.get())?],
        )?;
        tx.commit()?;
        Ok(epoch)
    }

    pub(crate) fn connect(
        &mut self,
        peer: &PeerDigest,
        request: &Connect,
        epoch: NonZeroU64,
        current: i64,
    ) -> Result<Connected> {
        protocol(request.protocol)?;
        if request.agent.generation.get() > i64::MAX as u64 {
            return Err(Error::invalid(
                "worker incarnation generation exceeds its supported range",
            ));
        }

        uuid::Uuid::parse_str(request.boot_id.as_str())
            .map_err(|_| Error::invalid("invalid worker kernel boot identity"))?;
        if request.last_controller_epoch > epoch.get() {
            return Err(Error::conflict(
                "controller incarnation is older than the worker's retained history",
            ));
        }

        let tx = self.connection.write()?;
        check_epoch(&tx, epoch)?;
        let member = authorize(&tx, peer, current)?;
        let existing = load(&tx, member.node)?;
        if let Some(stored) = existing {
            if request.agent.generation < stored.agent.generation
                || (request.agent.generation == stored.agent.generation
                    && (request.agent.id != stored.agent.id || request.boot_id != stored.boot_id))
            {
                return Err(Error::conflict(
                    "worker incarnation is stale or conflicts with its accepted generation",
                ));
            }
            if request.agent == stored.agent && stored.controller_epoch == epoch {
                if matches!(stored.phase, Phase::Disconnected { .. }) {
                    return Err(Error::conflict(
                        "worker incarnation was closed; start a new agent generation",
                    ));
                }
                return Ok(Connected {
                    protocol: versions::CLUSTER_PROTOCOL,
                    session: WorkerSession {
                        cluster: self.identity.info.id,
                        node: member.node,
                        agent: request.agent,
                        controller_epoch: epoch,
                    },
                });
            }
        }

        save(
            &tx,
            member.node,
            &Stored {
                agent: request.agent,
                boot_id: request.boot_id.clone(),
                controller_epoch: epoch,
                phase: Phase::Connected { last: None },
            },
        )?;
        tx.commit()?;
        Ok(Connected {
            protocol: versions::CLUSTER_PROTOCOL,
            session: WorkerSession {
                cluster: self.identity.info.id,
                node: member.node,
                agent: request.agent,
                controller_epoch: epoch,
            },
        })
    }

    pub(crate) fn heartbeat(
        &mut self,
        peer: &PeerDigest,
        request: &Heartbeat,
        epoch: NonZeroU64,
        current: i64,
        seen_ms: u64,
    ) -> Result<Ack> {
        protocol(request.protocol)?;
        let tx = self.connection.write()?;
        check_epoch(&tx, epoch)?;
        let member = authorize(&tx, peer, current)?;
        let mut stored = load(&tx, member.node)?
            .ok_or_else(|| Error::conflict("worker must establish a session before reporting"))?;
        check_session(&stored, request.session, expected_session(self.identity.info.id, &stored, epoch, member.node))?;
        if let Some(Ingress::Libp2p {
            peer: transport_peer,
            ..
        }) = request.report.ingress
        {
            let binding =
                super::peers::authorize(&tx, self.identity.info.id, transport_peer, peer, current)?;
            if binding.node != member.node || binding.role != Role::Worker {
                return Err(Error::invalid(
                    "reported peer destination belongs to another worker",
                ));
            }
        }

        if request.report.id != member.node || request.report.boot_id != stored.boot_id {
            return Err(Error::invalid(
                "capacity observation belongs to a different worker or boot",
            ));
        }

        let cap = &request.report.capacity;
        if request
            .report
            .peer_network
            .is_some_and(|reservation| !reservation.fits(cap.memory_total_mib))
            || request.report.peer_network.is_none()
                && (self.identity.info.libp2p.is_some()
                    || matches!(request.report.ingress, Some(Ingress::Libp2p { .. })))
        {
            return Err(Error::invalid(
                "invalid or missing peer networking memory reservation",
            ));
        }

        if let Some(scheduling) = &request.report.scheduling {
            if scheduling.overhead_mib < 128
                || scheduling.overhead_mib > cap.memory_total_mib
                || scheduling.public_egress_mib > cap.memory_total_mib
            {
                return Err(Error::invalid("invalid worker scheduling budget"));
            }
        }

        if request.report.operating_system != "linux"
            || request.report.architecture != "x86_64"
            || request.report.runtimes.is_empty()
            || cap.logical_cpus == 0
            || cap.logical_cpus > 4096
            || cap.memory_total_mib == 0
            || cap.memory_available_mib > cap.memory_total_mib
            || cap.storage_total_bytes == 0
            || cap.storage_available_bytes > cap.storage_total_bytes
        {
            return Err(Error::invalid(
                "invalid or unsupported worker capacity report",
            ));
        }

        let Phase::Connected { last } = &stored.phase else {
            return Err(Error::conflict("worker incarnation was closed"));
        };
        let sha = digest(&serde_json::to_vec(request)?);
        let previous = last.as_ref().map_or(0, |v| v.sequence.get());
        if request.sequence.get() == previous && last.as_ref().is_some_and(|v| v.sha == sha) {
            return Ok(Ack {
                volumes: request.report.has(Capability::RemoteVolumes),
                controllers: controllers(&tx)?,
                protocol: versions::CLUSTER_PROTOCOL,
                session: request.session,
                sequence: request.sequence,
            });
        }

        if previous.checked_add(1) != Some(request.sequence.get()) {
            return Err(Error::conflict(
                "worker observation sequence is stale, conflicting, or has a gap",
            ));
        }

        stored.phase = Phase::Connected {
            last: Some(Receipt {
                sequence: request.sequence,
                sha,
                seen_ms,
                report: request.report.clone(),
            }),
        };
        save(&tx, member.node, &stored)?;
        let controllers = controllers(&tx)?;
        tx.commit()?;
        Ok(Ack {
            volumes: request.report.has(Capability::RemoteVolumes),
            controllers,
            protocol: versions::CLUSTER_PROTOCOL,
            session: request.session,
            sequence: request.sequence,
        })
    }

    pub(crate) fn disconnect(
        &mut self,
        peer: &PeerDigest,
        request: &Disconnect,
        epoch: NonZeroU64,
        current: i64,
    ) -> Result<Ack> {
        protocol(request.protocol)?;
        let tx = self.connection.write()?;
        check_epoch(&tx, epoch)?;
        let member = authorize(&tx, peer, current)?;
        let mut stored =
            load(&tx, member.node)?.ok_or_else(|| Error::conflict("worker session is unknown"))?;
        check_session(&stored, request.session, expected_session(self.identity.info.id, &stored, epoch, member.node))?;
        match &stored.phase {
            Phase::Disconnected { sequence, .. } if *sequence == request.sequence => {
                return Ok(Ack {
                    volumes: false,
                    controllers: Vec::new(),
                    protocol: versions::CLUSTER_PROTOCOL,
                    session: request.session,
                    sequence: request.sequence,
                });
            }
            Phase::Disconnected { .. } => {
                return Err(Error::conflict("worker incarnation was already closed"));
            }
            Phase::Connected { last }
                if last.as_ref().map_or(0, |v| v.sequence.get()).checked_add(1)
                    != Some(request.sequence.get()) =>
            {
                return Err(Error::conflict("disconnect sequence is stale or has a gap"));
            }
            _ => {}
        }

        if let Phase::Connected { last } = stored.phase {
            stored.phase = Phase::Disconnected {
                sequence: request.sequence,
                last,
            };
        }

        save(&tx, member.node, &stored)?;
        tx.commit()?;
        Ok(Ack {
            volumes: false,
            controllers: Vec::new(),
            protocol: versions::CLUSTER_PROTOCOL,
            session: request.session,
            sequence: request.sequence,
        })
    }

    pub(crate) fn nodes(&self, epoch: NonZeroU64, current_ms: u64) -> Result<Vec<Node>> {
        check_epoch(&self.connection, epoch)?;
        self.nodes_at(epoch, current_ms)
    }

    pub(crate) fn listing(&self, current_ms: u64) -> Result<Vec<Node>> {
        let epoch: i64 = self.connection.query_row(
            "SELECT generation FROM controller_epoch WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        let epoch = u64::try_from(epoch)
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or_else(|| Error::internal("invalid controller incarnation"))?;
        self.nodes_at(epoch, current_ms)
    }

    fn nodes_at(&self, epoch: NonZeroU64, current_ms: u64) -> Result<Vec<Node>> {
        let mut statement = self
            .connection
            .prepare("SELECT id,role,revoked FROM nodes WHERE role<>'controller' ORDER BY id")?;
        let records = statement.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, bool>(2)?,
            ))
        })?;
        let mut result = Vec::new();
        for row in records {
            let (id, role, revoked) = row?;
            let id: NodeId = id.parse().map_err(|error| {
                Error::internal("registry holds an invalid node id").with_source(error)
            })?;
            let stored = load(&self.connection, id)?;
            let mut node = Node {
                loss: None,
                draining: false,
                id,
                role: role.parse()?,
                availability: Availability::NeverConnected,
                agent: None,
                controller_epoch: None,
                last_sequence: None,
                observation_age_ms: None,
                report: None,
            };
            if let Some(stored) = stored {
                node.agent = Some(stored.agent);
                node.controller_epoch = Some(stored.controller_epoch);
                node.availability = Availability::Offline;
                let connected = matches!(&stored.phase, Phase::Connected { .. });
                let last = match stored.phase {
                    Phase::Connected { last } | Phase::Disconnected { last, .. } => last,
                };
                if let Some(last) = last {
                    let age = if stored.controller_epoch == epoch {
                        current_ms.checked_sub(last.seen_ms)
                    } else {
                        None
                    };
                    if connected && age.is_some_and(|v| v < LIVE_MS) {
                        node.availability = Availability::Online;
                    }

                    node.observation_age_ms = age;
                    node.last_sequence = Some(last.sequence);
                    node.report = Some(last.report);
                }
            }

            if revoked {
                node.availability = Availability::Revoked;
            }

            result.push(node);
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests;
