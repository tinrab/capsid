//! Ordered worker sessions make delayed observations distinguishable from liveness.

use super::{
    Endpoint, Role, digest,
    registry::{Registry, authorize, controllers},
};
use crate::{
    domain::{AgentTag, NodeId},
    failure::Loss,
    host,
    node::{Capability, Ingress, Inspection},
    versions,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::{error::Error, io, num::NonZeroU64};

pub(super) const LIVE_MILLIS: u64 = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Session {
    pub node: NodeId,
    pub agent: AgentTag,
    pub controller_epoch: NonZeroU64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Connect {
    pub protocol: u32,
    pub agent: AgentTag,
    pub boot_id: String,
    pub last_controller_epoch: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Connected {
    pub protocol: u32,
    pub session: Session,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Heartbeat {
    pub protocol: u32,
    pub session: Session,
    pub sequence: NonZeroU64,
    pub report: Inspection,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Disconnect {
    pub protocol: u32,
    pub session: Session,
    pub sequence: NonZeroU64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Ack {
    /// The controller accepted the worker's volume catalogue capability.
    pub volumes: bool,
    /// Every controller's endpoint, so nodes learn controllers that joined
    /// after their enrollment.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub controllers: Vec<Endpoint>,
    pub protocol: u32,
    pub session: Session,
    pub sequence: NonZeroU64,
}

/// Connectivity observations do not prove that a remote workload stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    /// Enrolled credentials have not reported an agent session.
    NeverConnected,
    /// A fresh observation belongs to the current controller and worker incarnation.
    Online,
    /// The worker disconnected, timed out, or has not reconnected after controller restart.
    Offline,
    /// The controller revoked this worker identity.
    Revoked,
}

/// Registered worker and its last accepted host observation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Node {
    /// Durable communication-loss assessment, separate from execution ownership.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss: Option<Loss>,
    /// Controller scheduling policy, independent of connectivity.
    #[serde(default)]
    pub draining: bool,
    /// Persistent node identity.
    pub id: NodeId,
    /// Authorized certificate role.
    pub role: Role,
    /// Current connectivity, independent of VM execution ownership.
    pub availability: Availability,
    /// Last accepted agent incarnation, if it has connected.
    pub agent: Option<AgentTag>,
    /// Controller incarnation that accepted the observation.
    pub controller_epoch: Option<NonZeroU64>,
    /// Sequence of the last accepted observation.
    pub last_sequence: Option<NonZeroU64>,
    /// Age in milliseconds only when the observation belongs to this controller.
    pub observation_age_ms: Option<u64>,
    /// Last accepted capacity report. Offline data remains historical.
    pub report: Option<Inspection>,
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    sequence: NonZeroU64,
    sha: String,
    seen_millis: u64,
    report: Inspection,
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
    boot_id: String,
    controller_epoch: NonZeroU64,
    phase: Phase,
}

fn db(e: impl Error + Send + Sync + 'static) -> io::Error {
    io::Error::other(e)
}
fn conflict(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::AlreadyExists, message)
}
fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn execution_pending(error: io::Error) -> io::Error {
    if error.kind() == io::ErrorKind::AlreadyExists {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            "worker execution session requires reconnection or a fresh heartbeat",
        )
    } else {
        error
    }
}
fn load(connection: &Connection, node: NodeId) -> io::Result<Option<Stored>> {
    let record: Option<String> = connection
        .query_row(
            "SELECT record FROM worker_sessions WHERE node=?1",
            [node.to_string()],
            |r| r.get(0),
        )
        .optional()
        .map_err(db)?;
    record
        .map(|v| serde_json::from_str(&v).map_err(db))
        .transpose()
}
fn save(connection: &Connection, node: NodeId, stored: &Stored) -> io::Result<()> {
    connection
        .execute(
            "INSERT INTO worker_sessions VALUES(?1,?2) ON CONFLICT(node) DO UPDATE
        SET record=excluded.record",
            params![node.to_string(), serde_json::to_string(stored).map_err(db)?],
        )
        .map_err(db)?;
    Ok(())
}
fn check_epoch(connection: &Connection, epoch: NonZeroU64) -> io::Result<()> {
    let current: i64 = connection
        .query_row(
            "SELECT generation FROM controller_epoch WHERE id=1",
            [],
            |r| r.get(0),
        )
        .map_err(db)?;
    if current != i64::try_from(epoch.get()).map_err(db)? {
        return Err(conflict(
            "controller incarnation changed; reconnect before reporting",
        ));
    }
    Ok(())
}
fn check_session(
    stored: &Stored,
    session: Session,
    epoch: NonZeroU64,
    node: NodeId,
) -> io::Result<()> {
    if session.node != node
        || session.agent != stored.agent
        || session.controller_epoch != epoch
        || stored.controller_epoch != epoch
    {
        return Err(conflict(
            "worker session is superseded or belongs to an older controller",
        ));
    }
    Ok(())
}
fn protocol(value: u32) -> io::Result<()> {
    if value != versions::CLUSTER {
        return Err(invalid("unsupported worker session protocol"));
    }
    Ok(())
}

impl Registry<'_> {
    pub(super) fn with_execution<T>(
        &mut self,
        peer: &str,
        session: Session,
        epoch: NonZeroU64,
        action: impl FnOnce(&Inspection) -> io::Result<T>,
    ) -> io::Result<T> {
        self.with_attachment_execution(peer, session, epoch, None, action)
    }

    pub(super) fn with_attachment_execution<T>(
        &mut self,
        peer: &str,
        session: Session,
        epoch: NonZeroU64,
        proxy: Option<&super::proxy::relay::Plan>,
        action: impl FnOnce(&Inspection) -> io::Result<T>,
    ) -> io::Result<T> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db)?;
        check_epoch(&tx, epoch).map_err(execution_pending)?;
        let member = authorize(&tx, peer, super::now()?)?;
        if session.node != member.node {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "worker execution session belongs to another node",
            ));
        }
        if let Some(proxy) = proxy {
            super::proxy::relay::check(&tx, proxy)?;
        }
        let stored = load(&tx, member.node)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "worker execution session is not connected",
            )
        })?;
        check_session(&stored, session, epoch, member.node).map_err(execution_pending)?;
        let Phase::Connected { last: Some(last) } = &stored.phase else {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "worker must publish a fresh heartbeat before execution requests",
            ));
        };
        let fresh = host::boot_time()?
            .millis
            .checked_sub(last.seen_millis)
            .is_some_and(|age| age < LIVE_MILLIS);
        if !fresh {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "worker must publish a fresh heartbeat before execution requests",
            ));
        }
        let result = action(&last.report)?;
        tx.commit().map_err(db)?;
        Ok(result)
    }
    pub(super) fn next_controller_epoch(&mut self) -> io::Result<NonZeroU64> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db)?;
        let previous: i64 = tx
            .query_row(
                "SELECT generation FROM controller_epoch WHERE id=1",
                [],
                |r| r.get(0),
            )
            .map_err(db)?;
        let epoch = previous
            .checked_add(1)
            .and_then(|v| u64::try_from(v).ok())
            .and_then(NonZeroU64::new)
            .ok_or_else(|| io::Error::other("controller incarnation counter exhausted"))?;
        tx.execute(
            "UPDATE controller_epoch SET generation=?1 WHERE id=1",
            [i64::try_from(epoch.get()).map_err(db)?],
        )
        .map_err(db)?;
        tx.commit().map_err(db)?;
        Ok(epoch)
    }

    pub(super) fn connect(
        &mut self,
        peer: &str,
        request: &Connect,
        epoch: NonZeroU64,
        current: i64,
    ) -> io::Result<Connected> {
        protocol(request.protocol)?;
        if request.agent.generation.get() > i64::MAX as u64 {
            return Err(invalid(
                "worker incarnation generation exceeds its supported range",
            ));
        }
        uuid::Uuid::parse_str(&request.boot_id)
            .map_err(|_| invalid("invalid worker kernel boot identity"))?;
        if request.last_controller_epoch > epoch.get() {
            return Err(conflict(
                "controller incarnation is older than the worker's retained history",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db)?;
        check_epoch(&tx, epoch)?;
        let member = authorize(&tx, peer, current)?;
        let existing = load(&tx, member.node)?;
        if let Some(stored) = existing {
            if request.agent.generation < stored.agent.generation
                || (request.agent.generation == stored.agent.generation
                    && (request.agent.id != stored.agent.id || request.boot_id != stored.boot_id))
            {
                return Err(conflict(
                    "worker incarnation is stale or conflicts with its accepted generation",
                ));
            }
            if request.agent == stored.agent && stored.controller_epoch == epoch {
                if matches!(stored.phase, Phase::Disconnected { .. }) {
                    return Err(conflict(
                        "worker incarnation was closed; start a new agent generation",
                    ));
                }
                return Ok(Connected {
                    protocol: versions::CLUSTER,
                    session: Session {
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
        tx.commit().map_err(db)?;
        Ok(Connected {
            protocol: versions::CLUSTER,
            session: Session {
                node: member.node,
                agent: request.agent,
                controller_epoch: epoch,
            },
        })
    }

    pub(super) fn heartbeat(
        &mut self,
        peer: &str,
        request: &Heartbeat,
        epoch: NonZeroU64,
        current: i64,
        seen_millis: u64,
    ) -> io::Result<Ack> {
        protocol(request.protocol)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db)?;
        check_epoch(&tx, epoch)?;
        let member = authorize(&tx, peer, current)?;
        let mut stored = load(&tx, member.node)?
            .ok_or_else(|| conflict("worker must establish a session before reporting"))?;
        check_session(&stored, request.session, epoch, member.node)?;
        if let Some(Ingress::Libp2p {
            peer: transport_peer,
            ..
        }) = request.report.ingress
        {
            let binding =
                super::peers::authorize(&tx, self.identity.info.id, transport_peer, peer, current)?;
            if binding.node != member.node || binding.role != Role::Worker {
                return Err(invalid(
                    "reported peer destination belongs to another worker",
                ));
            }
        }
        if request.report.id != member.node || request.report.boot_id != stored.boot_id {
            return Err(invalid(
                "capacity observation belongs to a different worker or boot",
            ));
        }
        let cap = &request.report.capacity;
        if request
            .report
            .peer_network
            .is_some_and(|reservation| !reservation.validate(cap.memory_total_mib))
            || request.report.peer_network.is_none()
                && (self.identity.info.libp2p.is_some()
                    || matches!(request.report.ingress, Some(Ingress::Libp2p { .. })))
        {
            return Err(invalid(
                "invalid or missing peer networking memory reservation",
            ));
        }
        if let Some(scheduling) = &request.report.scheduling {
            crate::node::validate_labels(&scheduling.labels)?;
            if scheduling.overhead_mib < 128
                || scheduling.overhead_mib > cap.memory_total_mib
                || scheduling.public_egress_mib > cap.memory_total_mib
            {
                return Err(invalid("invalid worker scheduling budget"));
            }
        }
        if request.report.operating_system != "linux"
            || request.report.architecture != "x86_64"
            || request.report.runtime != "firecracker"
            || cap.logical_cpus == 0
            || cap.logical_cpus > 4096
            || cap.memory_total_mib == 0
            || cap.memory_available_mib > cap.memory_total_mib
            || cap.storage_total_bytes == 0
            || cap.storage_available_bytes > cap.storage_total_bytes
        {
            return Err(invalid("invalid or unsupported worker capacity report"));
        }
        let Phase::Connected { last } = &stored.phase else {
            return Err(conflict("worker incarnation was closed"));
        };
        let sha = digest(&serde_json::to_vec(request).map_err(db)?);
        let previous = last.as_ref().map_or(0, |v| v.sequence.get());
        if request.sequence.get() == previous && last.as_ref().is_some_and(|v| v.sha == sha) {
            return Ok(Ack {
                volumes: request.report.has(Capability::RemoteVolumes),
                controllers: controllers(&tx)?,
                protocol: versions::CLUSTER,
                session: request.session,
                sequence: request.sequence,
            });
        }
        if previous.checked_add(1) != Some(request.sequence.get()) {
            return Err(conflict(
                "worker observation sequence is stale, conflicting, or has a gap",
            ));
        }
        stored.phase = Phase::Connected {
            last: Some(Receipt {
                sequence: request.sequence,
                sha,
                seen_millis,
                report: request.report.clone(),
            }),
        };
        save(&tx, member.node, &stored)?;
        let controllers = controllers(&tx)?;
        tx.commit().map_err(db)?;
        Ok(Ack {
            volumes: request.report.has(Capability::RemoteVolumes),
            controllers,
            protocol: versions::CLUSTER,
            session: request.session,
            sequence: request.sequence,
        })
    }

    pub(super) fn disconnect(
        &mut self,
        peer: &str,
        request: &Disconnect,
        epoch: NonZeroU64,
        current: i64,
    ) -> io::Result<Ack> {
        protocol(request.protocol)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db)?;
        check_epoch(&tx, epoch)?;
        let member = authorize(&tx, peer, current)?;
        let mut stored =
            load(&tx, member.node)?.ok_or_else(|| conflict("worker session is unknown"))?;
        check_session(&stored, request.session, epoch, member.node)?;
        match &stored.phase {
            Phase::Disconnected { sequence, .. } if *sequence == request.sequence => {
                return Ok(Ack {
                    volumes: false,
                    controllers: Vec::new(),
                    protocol: versions::CLUSTER,
                    session: request.session,
                    sequence: request.sequence,
                });
            }
            Phase::Disconnected { .. } => {
                return Err(conflict("worker incarnation was already closed"));
            }
            Phase::Connected { last }
                if last.as_ref().map_or(0, |v| v.sequence.get()).checked_add(1)
                    != Some(request.sequence.get()) =>
            {
                return Err(conflict("disconnect sequence is stale or has a gap"));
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
        tx.commit().map_err(db)?;
        Ok(Ack {
            volumes: false,
            controllers: Vec::new(),
            protocol: versions::CLUSTER,
            session: request.session,
            sequence: request.sequence,
        })
    }

    /// Nodes as seen by the controller incarnation `epoch`, which must be current.
    pub(super) fn nodes(&self, epoch: NonZeroU64, current_millis: u64) -> io::Result<Vec<Node>> {
        check_epoch(&self.connection, epoch)?;
        self.nodes_at(epoch, current_millis)
    }

    /// Nodes as seen by the current incarnation, for operators. A follower's
    /// answer may lag the leader's.
    pub(super) fn listing(&self, current_millis: u64) -> io::Result<Vec<Node>> {
        let epoch: i64 = self
            .connection
            .query_row(
                "SELECT generation FROM controller_epoch WHERE id=1",
                [],
                |r| r.get(0),
            )
            .map_err(db)?;
        let epoch = u64::try_from(epoch)
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or_else(|| io::Error::other("invalid controller incarnation"))?;
        self.nodes_at(epoch, current_millis)
    }

    fn nodes_at(&self, epoch: NonZeroU64, current_millis: u64) -> io::Result<Vec<Node>> {
        let mut statement = self
            .connection
            .prepare("SELECT id,role,revoked FROM nodes WHERE role<>'controller' ORDER BY id")
            .map_err(db)?;
        let records = statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            })
            .map_err(db)?;
        let mut result = Vec::new();
        for row in records {
            let (id, role, revoked) = row.map_err(db)?;
            let id: NodeId = id.parse().map_err(db)?;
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
                        current_millis.checked_sub(last.seen_millis)
                    } else {
                        None
                    };
                    if connected && age.is_some_and(|v| v < LIVE_MILLIS) {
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
