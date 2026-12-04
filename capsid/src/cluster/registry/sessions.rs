use std::num::NonZeroU64;

use capsid_identity::{Identity, MemberInfo, PeerDigest};
use capsid_model::{
    AgentTag, Category, NodeId,
    cluster::{Role, WorkerSession},
    time::{BootId, UnixMillis},
    versions,
};
use capsid_store::node::{Capability, Ingress, Report};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};

use super::{Registry, authorize, authorize_peer, controller_epoch, controllers};
use capsid_cluster_protocol::{digest, sessions::{Ack, Availability, Connect, Connected, Disconnect, Heartbeat, LIVE_MS, Node}};
use crate::cluster::proxy::relay;
use capsid_error::{Error, Result};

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
            [node],
            |r| r.get(0),
        )
        .optional()?;
    Ok(record.map(|v| serde_json::from_str(&v)).transpose()?)
}

fn save(connection: &Connection, node: NodeId, stored: &Stored) -> Result<()> {
    connection.execute(
        "INSERT INTO worker_sessions VALUES(?1,?2) ON CONFLICT(node) DO UPDATE
        SET record=excluded.record",
        params![node, serde_json::to_string(stored)?],
    )?;
    Ok(())
}

pub(crate) fn check_epoch(connection: &Connection, epoch: NonZeroU64) -> Result<()> {
    if controller_epoch(connection)? != epoch.get() {
        return Err(Error::conflict(
            "controller incarnation changed; reconnect before reporting",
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

impl Registry {
    fn worker_session(
        identity: &Identity,
        node: NodeId,
        agent: AgentTag,
        epoch: NonZeroU64,
    ) -> WorkerSession {
        WorkerSession {
            cluster: identity.info.id,
            node,
            agent,
            controller_epoch: epoch,
        }
    }

    // Authorizes the caller and loads the session it reports under.
    fn authorize_session(
        identity: &Identity,
        tx: &Transaction<'_>,
        peer: &PeerDigest,
        session: WorkerSession,
        epoch: NonZeroU64,
        current: UnixMillis,
    ) -> Result<(MemberInfo, Stored)> {
        check_epoch(tx, epoch)?;
        let member = authorize(tx, peer, current, Role::Worker)?;
        if session.node != member.node {
            return Err(Error::denied("worker session belongs to another node"));
        }

        let stored = load(tx, member.node)?
            .ok_or_else(|| Error::conflict("worker must establish a session before reporting"))?;
        if session != Self::worker_session(identity, member.node, stored.agent, epoch)
            || stored.controller_epoch != epoch
        {
            return Err(Error::conflict(
                "worker session is superseded or belongs to an older controller",
            ));
        }
        Ok((member, stored))
    }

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
        proxy: Option<&capsid_cluster_protocol::relay::Plan>,
        action: impl FnOnce(&Report) -> Result<T>,
    ) -> Result<T> {
        let tx = self.connection.write()?;
        let (_, stored) =
            Self::authorize_session(&self.identity, &tx, peer, session, epoch, UnixMillis::now())
                .map_err(execution_pending)?;
        if let Some(proxy) = proxy {
            relay::check(&tx, proxy)?;
        }

        let Phase::Connected { last: Some(last) } = &stored.phase else {
            return Err(Error::busy(
                "worker must publish a fresh heartbeat before execution requests",
            ));
        };
        let fresh = capsid_host::boot_time()?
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
        let epoch = controller_epoch(&tx)?
            .checked_add(1)
            .filter(|epoch| i64::try_from(*epoch).is_ok())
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
        current: UnixMillis,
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
        let member = authorize(&tx, peer, current, Role::Worker)?;
        let connected = Connected {
            protocol: versions::CLUSTER_PROTOCOL,
            session: Self::worker_session(&self.identity, member.node, request.agent, epoch),
        };
        if let Some(stored) = load(&tx, member.node)? {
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
                return Ok(connected);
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
        Ok(connected)
    }

    pub(crate) fn heartbeat(
        &mut self,
        peer: &PeerDigest,
        request: &Heartbeat,
        epoch: NonZeroU64,
        current: UnixMillis,
        seen_ms: u64,
    ) -> Result<Ack> {
        protocol(request.protocol)?;
        let tx = self.connection.write()?;
        let (member, mut stored) =
            Self::authorize_session(&self.identity, &tx, peer, request.session, epoch, current)?;
        Self::check_report(
            &self.identity,
            &tx,
            peer,
            &member,
            &stored,
            &request.report,
            current,
        )?;
        let Phase::Connected { last } = &stored.phase else {
            return Err(Error::conflict("worker incarnation was closed"));
        };
        let sha = digest(&serde_json::to_vec(request)?);
        let previous = last.as_ref().map_or(0, |v| v.sequence.get());
        let volumes = request.report.has(Capability::RemoteVolumes);
        if request.sequence.get() == previous && last.as_ref().is_some_and(|v| v.sha == sha) {
            return Ok(Ack::new(
                request.session,
                request.sequence,
                volumes,
                controllers(&tx)?,
            ));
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
        Ok(Ack::new(
            request.session,
            request.sequence,
            volumes,
            controllers,
        ))
    }

    fn check_report(
        identity: &Identity,
        tx: &Transaction<'_>,
        peer: &PeerDigest,
        member: &MemberInfo,
        stored: &Stored,
        report: &Report,
        current: UnixMillis,
    ) -> Result<()> {
        if let Some(Ingress::Libp2p {
            peer: transport_peer,
            ..
        }) = report.ingress
        {
            let binding = authorize_peer(tx, identity.info.id, transport_peer, peer, current)?;
            if binding.node != member.node || binding.role != Role::Worker {
                return Err(Error::invalid(
                    "reported peer destination belongs to another worker",
                ));
            }
        }

        if report.id != member.node || report.boot_id != stored.boot_id {
            return Err(Error::invalid(
                "capacity observation belongs to a different worker or boot",
            ));
        }
        Ok(report.validate(identity.info.libp2p.is_some())?)
    }

    pub(crate) fn disconnect(
        &mut self,
        peer: &PeerDigest,
        request: &Disconnect,
        epoch: NonZeroU64,
        current: UnixMillis,
    ) -> Result<Ack> {
        protocol(request.protocol)?;
        let tx = self.connection.write()?;
        let (member, mut stored) =
            Self::authorize_session(&self.identity, &tx, peer, request.session, epoch, current)?;
        let closed = Ack::closed(request.session, request.sequence);
        let last = match stored.phase {
            Phase::Disconnected { sequence, .. } if sequence == request.sequence => {
                return Ok(closed);
            }
            Phase::Disconnected { .. } => {
                return Err(Error::conflict("worker incarnation was already closed"));
            }
            Phase::Connected { last } => last,
        };
        if last.as_ref().map_or(0, |v| v.sequence.get()).checked_add(1)
            != Some(request.sequence.get())
        {
            return Err(Error::conflict("disconnect sequence is stale or has a gap"));
        }

        stored.phase = Phase::Disconnected {
            sequence: request.sequence,
            last,
        };
        save(&tx, member.node, &stored)?;
        tx.commit()?;
        Ok(closed)
    }

    pub(crate) fn nodes(&self, epoch: NonZeroU64, current_ms: u64) -> Result<Vec<Node>> {
        check_epoch(&self.connection, epoch)?;
        self.nodes_at(epoch, current_ms)
    }

    pub(crate) fn listing(&self, current_ms: u64) -> Result<Vec<Node>> {
        let epoch = NonZeroU64::new(controller_epoch(&self.connection)?)
            .ok_or_else(|| Error::internal("invalid controller incarnation"))?;
        self.nodes_at(epoch, current_ms)
    }

    pub(crate) fn node(&self, id: NodeId, current_ms: u64) -> Result<Option<Node>> {
        // Before the first leadership no worker has a session to observe.
        let epoch = NonZeroU64::new(controller_epoch(&self.connection)?).unwrap_or(NonZeroU64::MIN);
        Ok(self
            .nodes_at(epoch, current_ms)?
            .into_iter()
            .find(|node| node.id == id))
    }

    // The one gate for work that targets a worker: the node is an enrolled,
    // unrevoked worker whose last report advertises every required capability.
    pub(crate) fn require_worker(&self, id: NodeId, required: &[Capability]) -> Result<Report> {
        let node = self
            .node(id, capsid_host::boot_time()?.ms)?
            .filter(|node| node.role == Role::Worker && node.availability != Availability::Revoked)
            .ok_or_else(|| Error::denied("target is not an enrolled active worker"))?;
        let report = node
            .report
            .ok_or_else(|| Error::denied("target worker has not reported its capabilities"))?;
        if let Some(missing) = required.iter().find(|capability| !report.has(**capability)) {
            return Err(Error::unsupported(format!(
                "target worker does not advertise the {missing:?} capability"
            )));
        }
        Ok(report)
    }

    // Like `require_worker`, for work that needs the worker online now.
    pub(crate) fn require_online_worker(
        &self,
        id: NodeId,
        required: &[Capability],
    ) -> Result<Report> {
        let node = self
            .node(id, capsid_host::boot_time()?.ms)?
            .ok_or_else(|| Error::denied("target is not an enrolled active worker"))?;
        if !node.serves(required) {
            return Err(Error::busy(
                "worker is offline or does not advertise the capabilities this operation needs",
            ));
        }
        node.report
            .ok_or_else(|| Error::busy("worker has not reported its capabilities"))
    }

    fn nodes_at(&self, epoch: NonZeroU64, current_ms: u64) -> Result<Vec<Node>> {
        let mut statement = self
            .connection
            .prepare("SELECT id,role,revoked FROM nodes WHERE role<>'controller' ORDER BY id")?;
        let records = statement.query_map([], |r| {
            Ok((
                r.get::<_, NodeId>(0)?,
                r.get::<_, Role>(1)?,
                r.get::<_, bool>(2)?,
            ))
        })?;
        let mut result = Vec::new();
        for row in records {
            let (id, role, revoked) = row?;
            let mut node = Node {
                loss: None,
                draining: false,
                lost: false,
                id,
                role,
                availability: Availability::NeverConnected,
                agent: None,
                controller_epoch: None,
                last_sequence: None,
                observation_age_ms: None,
                report: None,
            };
            if let Some(stored) = load(&self.connection, id)? {
                observe(&mut node, stored, epoch, current_ms);
            }

            if revoked {
                node.availability = Availability::Revoked;
            }

            result.push(node);
        }
        Ok(result)
    }
}

fn observe(node: &mut Node, stored: Stored, epoch: NonZeroU64, current_ms: u64) {
    node.agent = Some(stored.agent);
    node.controller_epoch = Some(stored.controller_epoch);
    node.availability = Availability::Offline;
    let (connected, last) = match stored.phase {
        Phase::Connected { last } => (true, last),
        Phase::Disconnected { last, .. } => (false, last),
    };
    let Some(last) = last else {
        return;
    };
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
