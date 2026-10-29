//! Ordered worker sessions make delayed observations distinguishable from liveness.

use super::{
    Role, digest,
    registry::{Registry, authorize},
};
use crate::{
    domain::{AgentTag, NodeId},
    node::Inspection,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::{io, num::NonZeroU64};

pub(super) const VERSION: u32 = 1;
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume_version: Option<u32>,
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
    pub loss: Option<crate::failure::Loss>,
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

fn db(e: impl std::error::Error + Send + Sync + 'static) -> io::Error {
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
    connection.execute("INSERT INTO worker_sessions VALUES(?1,?2) ON CONFLICT(node) DO UPDATE SET record=excluded.record",params![node.to_string(),serde_json::to_string(stored).map_err(db)?]).map_err(db)?;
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
    if value != VERSION {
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
        let fresh = crate::host::boot_time()?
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
                    protocol: VERSION,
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
            protocol: VERSION,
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
        if let Some(crate::node::Ingress::Libp2p {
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
                    || matches!(
                        request.report.ingress,
                        Some(crate::node::Ingress::Libp2p { .. })
                    ))
        {
            return Err(invalid(
                "invalid or missing peer networking memory reservation",
            ));
        }
        if let Some(scheduling) = &request.report.scheduling {
            crate::node::validate_labels(&scheduling.labels)?;
            if scheduling.version != 1
                || scheduling.overhead_mib < 128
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
                volume_version: request
                    .report
                    .remote_volume_version
                    .filter(|version| *version == crate::remote_volumes::VERSION),
                protocol: VERSION,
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
        tx.commit().map_err(db)?;
        Ok(Ack {
            volume_version: request
                .report
                .remote_volume_version
                .filter(|version| *version == crate::remote_volumes::VERSION),
            protocol: VERSION,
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
                    volume_version: None,
                    protocol: VERSION,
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
            volume_version: None,
            protocol: VERSION,
            session: request.session,
            sequence: request.sequence,
        })
    }

    pub(super) fn nodes(&self, epoch: NonZeroU64, current_millis: u64) -> io::Result<Vec<Node>> {
        check_epoch(&self.connection, epoch)?;
        let mut statement = self
            .connection
            .prepare("SELECT id,role,revoked FROM nodes ORDER BY id")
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
mod tests {
    use super::super::{Enrollment, initialize, now, pki};
    use super::*;
    use crate::domain::{AgentId, RequestId};

    type Result = std::result::Result<(), Box<dyn std::error::Error>>;
    #[test]
    fn test_heartbeat_rejects_unknown_peer_memory_budgets_without_advancing_the_report() -> Result {
        let fixture = Fixture::new()?;
        let mut registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
        let epoch = registry.next_controller_epoch()?;
        let hello = fixture.hello();
        let connected = registry.connect(&fixture.peer, &hello, epoch, fixture.current)?;
        let mut report = fixture.report(connected.session, &hello.boot_id, 1)?;
        report.report.peer_network = Some(cell_p2p::MemoryReservation {
            version: 0,
            memory_mib: 64,
        });
        assert!(
            registry
                .heartbeat(&fixture.peer, &report, epoch, fixture.current, 100)
                .is_err()
        );
        assert_eq!(registry.nodes(epoch, 100)?[0].last_sequence, None);
        report
            .report
            .peer_network
            .as_mut()
            .ok_or("missing reservation")?
            .version = cell_p2p::MEMORY_RESERVATION_VERSION;
        registry.heartbeat(&fixture.peer, &report, epoch, fixture.current, 101)?;
        assert_eq!(
            registry.nodes(epoch, 101)?[0]
                .report
                .as_ref()
                .ok_or("missing report")?
                .peer_network,
            report.report.peer_network
        );
        Ok(())
    }
    #[test]
    fn volume_negotiation_preserves_older_heartbeat_acknowledgements() -> Result {
        let fixture = Fixture::new()?;
        let mut registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
        let epoch = registry.next_controller_epoch()?;
        let hello = fixture.hello();
        let connected = registry.connect(&fixture.peer, &hello, epoch, fixture.current)?;
        let plain = fixture.report(connected.session, &hello.boot_id, 1)?;
        let ack = registry.heartbeat(&fixture.peer, &plain, epoch, fixture.current, 100)?;
        let wire = serde_json::to_value(&ack)?;
        assert!(wire.get("volume_version").is_none());
        assert_eq!(serde_json::from_value::<Ack>(wire)?.volume_version, None);
        let mut capable = fixture.report(connected.session, &hello.boot_id, 2)?;
        capable.report.remote_volume_version = Some(crate::remote_volumes::VERSION);
        assert_eq!(
            registry
                .heartbeat(&fixture.peer, &capable, epoch, fixture.current, 101)?
                .volume_version,
            Some(crate::remote_volumes::VERSION)
        );
        Ok(())
    }
    struct Fixture {
        root: tempfile::TempDir,
        identity: super::super::Identity,
        peer: String,
        node: NodeId,
        tag: AgentTag,
        current: i64,
    }
    impl Fixture {
        fn new() -> std::result::Result<Self, Box<dyn std::error::Error>> {
            let root = tempfile::tempdir()?;
            let identity = initialize(
                root.path(),
                NodeId::new(),
                "127.0.0.1:39999".parse()?,
                crate::cluster::ControlTransport::Tcp,
            )?;
            let current = now()?;
            let node = NodeId::new();
            let mut registry = Registry::open(&root.path().join("cluster"), &identity)?;
            let grant = registry.token(Role::Worker, 900, current)?;
            let certificate = registry.enroll(
                &Enrollment {
                    cluster: identity.info.id,
                    node,
                    role: Role::Worker,
                    token: grant.token,
                    csr: pki::csr(&rcgen::KeyPair::generate()?)?,
                },
                current,
            )?;
            Ok(Self {
                root,
                identity,
                peer: certificate.member.certificate_sha256,
                node,
                tag: AgentTag {
                    id: AgentId::new(),
                    generation: NonZeroU64::new(1).ok_or("zero")?,
                },
                current,
            })
        }
        fn hello(&self) -> Connect {
            Connect {
                protocol: VERSION,
                agent: self.tag,
                boot_id: RequestId::new().to_string(),
                last_controller_epoch: 0,
            }
        }
        fn report(&self, session: Session, boot: &str, sequence: u64) -> io::Result<Heartbeat> {
            Ok(Heartbeat {
                protocol: VERSION,
                session,
                sequence: NonZeroU64::new(sequence)
                    .ok_or_else(|| invalid("test sequence is zero"))?,
                report: Inspection {
                    peer_network: None,
                    ingress: None,
                    remote_volume_version: None,
                    management_version: None,
                    remote_copy_version: None,
                    workspace_data_version: None,
                    workspace_storage_version: None,
                    attachment_version: None,
                    scheduling: None,
                    private_network_version: None,
                    secret_environment_version: None,
                    restricted_egress_version: None,
                    execution_version: Some(crate::execution::VERSION),
                    execution_error: None,
                    id: self.node,
                    boot_id: boot.into(),
                    architecture: "x86_64".into(),
                    operating_system: "linux".into(),
                    runtime: "firecracker".into(),
                    diagnostic_unjailed: true,
                    capacity: crate::node::Capacity {
                        logical_cpus: 2,
                        memory_total_mib: 1024,
                        memory_available_mib: 512,
                        storage_total_bytes: 4096,
                        storage_available_bytes: 2048,
                    },
                },
            })
        }
    }

    #[test]
    fn test_worker_peer_destination_requires_its_own_enrolled_binding() -> Result {
        let fixture = Fixture::new()?;
        let mut registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
        let epoch = registry.next_controller_epoch()?;
        let hello = fixture.hello();
        let connected = registry.connect(&fixture.peer, &hello, epoch, fixture.current)?;
        let identity = cell_p2p::Identity::create(&fixture.root.path().join("peer"))?;
        let mut report = fixture.report(connected.session, &hello.boot_id, 1)?;
        report.report.peer_network = Some(cell_p2p::MemoryReservation {
            version: cell_p2p::MEMORY_RESERVATION_VERSION,
            memory_mib: 64,
        });
        report.report.ingress = Some(crate::node::Ingress::Libp2p {
            version: super::super::ingress::VERSION,
            peer: identity.peer_id(),
            connected: true,
        });
        assert!(
            registry
                .heartbeat(&fixture.peer, &report, epoch, fixture.current, 100)
                .is_err()
        );
        let member = registry.authenticate(&fixture.peer, fixture.current)?;
        let proof = super::super::peers::BindRequest::sign(&identity, &member, RequestId::new())?;
        registry.bind_peer(&fixture.peer, Role::Worker, &proof, fixture.current)?;
        registry.heartbeat(&fixture.peer, &report, epoch, fixture.current, 100)?;
        report.sequence = NonZeroU64::new(2).ok_or("zero")?;
        report.report.ingress = Some(crate::node::Ingress::Libp2p {
            version: super::super::ingress::VERSION,
            peer: cell_p2p::PeerId::random(),
            connected: true,
        });
        assert!(
            registry
                .heartbeat(&fixture.peer, &report, epoch, fixture.current, 101)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn duplicate_reports_do_not_refresh_liveness_and_stale_or_conflicting_reports_are_refused()
    -> Result {
        let fixture = Fixture::new()?;
        let mut registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
        let epoch = registry.next_controller_epoch()?;
        let hello = fixture.hello();
        let connected = registry.connect(&fixture.peer, &hello, epoch, fixture.current)?;
        let first = fixture.report(connected.session, &hello.boot_id, 1)?;
        registry.heartbeat(&fixture.peer, &first, epoch, fixture.current, 100)?;
        registry.heartbeat(&fixture.peer, &first, epoch, fixture.current, 20_000)?;
        assert_eq!(
            registry.nodes(epoch, 20_000)?[0].availability,
            Availability::Offline
        );
        let second = fixture.report(connected.session, &hello.boot_id, 2)?;
        registry.heartbeat(&fixture.peer, &second, epoch, fixture.current, 20_001)?;
        assert_eq!(
            registry.nodes(epoch, 20_002)?[0].availability,
            Availability::Online
        );
        assert!(
            registry
                .heartbeat(&fixture.peer, &first, epoch, fixture.current, 20_003)
                .is_err()
        );
        let mut conflicting = second;
        conflicting.report.capacity.logical_cpus = 3;
        assert!(
            registry
                .heartbeat(&fixture.peer, &conflicting, epoch, fixture.current, 20_003)
                .is_err()
        );
        let mut foreign = fixture.report(connected.session, &hello.boot_id, 3)?;
        foreign.report.id = NodeId::new();
        assert!(
            registry
                .heartbeat(&fixture.peer, &foreign, epoch, fixture.current, 20_003)
                .is_err()
        );
        assert_eq!(
            registry.nodes(epoch, 20_004)?[0]
                .last_sequence
                .map(NonZeroU64::get),
            Some(2)
        );
        Ok(())
    }

    #[test]
    fn newer_worker_incarnations_fence_delayed_messages_and_closed_sessions_cannot_revive() -> Result
    {
        let fixture = Fixture::new()?;
        let mut registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
        let epoch = registry.next_controller_epoch()?;
        let mut hello = fixture.hello();
        let first = registry
            .connect(&fixture.peer, &hello, epoch, fixture.current)?
            .session;
        let heartbeat = fixture.report(first, &hello.boot_id, 1)?;
        registry.heartbeat(&fixture.peer, &heartbeat, epoch, fixture.current, 100)?;
        let goodbye = Disconnect {
            protocol: VERSION,
            session: first,
            sequence: NonZeroU64::new(2).ok_or("zero")?,
        };
        registry.disconnect(&fixture.peer, &goodbye, epoch, fixture.current)?;
        registry.disconnect(&fixture.peer, &goodbye, epoch, fixture.current)?;
        assert!(
            registry
                .connect(&fixture.peer, &hello, epoch, fixture.current)
                .is_err()
        );
        assert!(
            registry
                .heartbeat(&fixture.peer, &heartbeat, epoch, fixture.current, 101)
                .is_err()
        );
        hello.agent = AgentTag {
            id: AgentId::new(),
            generation: NonZeroU64::new(2).ok_or("zero")?,
        };
        let second = registry
            .connect(&fixture.peer, &hello, epoch, fixture.current)?
            .session;
        registry.heartbeat(
            &fixture.peer,
            &fixture.report(second, &hello.boot_id, 1)?,
            epoch,
            fixture.current,
            102,
        )?;
        assert!(
            registry
                .disconnect(&fixture.peer, &goodbye, epoch, fixture.current)
                .is_err()
        );
        assert_eq!(registry.nodes(epoch, 103)?[0].agent, Some(hello.agent));
        assert_eq!(
            registry.nodes(epoch, 103)?[0].availability,
            Availability::Online
        );
        registry.revoke(fixture.node)?;
        assert_eq!(
            registry
                .heartbeat(
                    &fixture.peer,
                    &fixture.report(second, &hello.boot_id, 2)?,
                    epoch,
                    fixture.current,
                    104
                )
                .err()
                .ok_or("accepted revoked worker")?
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            registry.nodes(epoch, 104)?[0].availability,
            Availability::Revoked
        );
        Ok(())
    }

    #[test]
    fn controller_incarnations_require_reconnection_and_reject_a_worker_with_later_history()
    -> Result {
        let fixture = Fixture::new()?;
        let mut registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
        let first_epoch = registry.next_controller_epoch()?;
        let mut hello = fixture.hello();
        let first = registry
            .connect(&fixture.peer, &hello, first_epoch, fixture.current)?
            .session;
        let heartbeat = fixture.report(first, &hello.boot_id, 1)?;
        registry.heartbeat(&fixture.peer, &heartbeat, first_epoch, fixture.current, 100)?;
        let second_epoch = registry.next_controller_epoch()?;
        assert_eq!(
            registry.nodes(second_epoch, 101)?[0].availability,
            Availability::Offline
        );
        assert!(
            registry
                .heartbeat(&fixture.peer, &heartbeat, first_epoch, fixture.current, 101)
                .is_err()
        );
        assert!(
            registry
                .heartbeat(
                    &fixture.peer,
                    &heartbeat,
                    second_epoch,
                    fixture.current,
                    101
                )
                .is_err()
        );
        hello.last_controller_epoch = second_epoch.get() + 1;
        assert!(
            registry
                .connect(&fixture.peer, &hello, second_epoch, fixture.current)
                .is_err()
        );
        hello.last_controller_epoch = first_epoch.get();
        let second = registry
            .connect(&fixture.peer, &hello, second_epoch, fixture.current)?
            .session;
        registry.heartbeat(
            &fixture.peer,
            &fixture.report(second, &hello.boot_id, 1)?,
            second_epoch,
            fixture.current,
            102,
        )?;
        assert_eq!(
            registry.nodes(second_epoch, 103)?[0].availability,
            Availability::Online
        );
        Ok(())
    }

    #[test]
    fn version_one_registry_migrates_atomically_without_changing_accepted_credentials() -> Result {
        let fixture = Fixture::new()?;
        let path = fixture.root.path().join("cluster/registry.db");
        let connection = Connection::open(&path)?;
        connection.execute_batch("DROP TABLE peer_binding_receipts;DROP TABLE retired_peer_keys;DROP TABLE peer_bindings;DROP TABLE proxy_relays;DROP TABLE proxy_fences;DROP TABLE proxy_routes;DROP TABLE credential_recoveries;DROP TABLE controller_epoch;DROP TABLE worker_sessions;CREATE TABLE worker_sessions(unrecognized TEXT);PRAGMA user_version=1;")?;
        assert!(Registry::open(&fixture.root.path().join("cluster"), &fixture.identity).is_err());
        assert_eq!(
            connection.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name='controller_epoch'",
                [],
                |r| r.get::<_, i32>(0)
            )?,
            0
        );
        assert_eq!(
            connection.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))?,
            1
        );
        connection.execute_batch("DROP TABLE worker_sessions")?;
        drop(connection);
        let registry = Registry::open(&fixture.root.path().join("cluster"), &fixture.identity)?;
        assert_eq!(
            registry.authenticate(&fixture.peer, fixture.current)?.node,
            fixture.node
        );
        assert_eq!(
            registry
                .connection
                .pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))?,
            super::super::REGISTRY_SCHEMA_VERSION
        );
        Ok(())
    }
}
