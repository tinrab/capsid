use std::num::NonZeroU64;

use capsid_cluster_protocol::{
    relay::Plan,
    sessions::{Ack, Availability, Connect, Connected, Disconnect, Heartbeat, LIVE_MS, Node},
};
use capsid_core::Category;
use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_identity::{Identity, MemberInfo, PeerDigest};
use capsid_model::{
    AgentTag, AttemptId, NodeId,
    cluster::{Role, WorkerSession, era},
    time::{BootId, UnixMillis},
    versions,
};
use capsid_placement::node::{Ingress, Report};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    Moment, Registry, accepted_epoch, authorize, authorize_peer, controller_epoch, controllers,
    poll::{self, generation_fits},
    relay,
};

const WORKER_SESSION_BY_NODE: &str = "SELECT record FROM worker_sessions WHERE node = ?1";

const PUT_WORKER_SESSION: &str =
    "INSERT INTO worker_sessions (node, record) VALUES (?1, ?2) ON CONFLICT(node) DO UPDATE
        SET record = excluded.record";

const UPDATE_CONTROLLER_EPOCH: &str = "UPDATE controller_epoch SET generation = ?1 WHERE id = 1";

const LIST_MEMBERS: &str = "
    SELECT id, role, revoked_at IS NOT NULL, adopted, COALESCE(node_marks.record, '{}')
    FROM nodes LEFT JOIN node_marks ON node_marks.node = nodes.id
    WHERE role <> 'controller' ORDER BY id";

const RESTORED: &str =
    "SELECT EXISTS(SELECT 1 FROM controller_epoch WHERE id = 1 AND restored_at IS NOT NULL)";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Receipt {
    pub(crate) sequence: NonZeroU64,

    pub(crate) sha: ContentDigest,

    pub(crate) seen_ms: u64,

    pub(crate) report: Report,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Phase {
    Connected {
        last: Option<Receipt>,
    },
    Disconnected {
        sequence: NonZeroU64,
        last: Option<Receipt>,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Stored {
    pub(crate) agent: AgentTag,

    pub(crate) boot_id: BootId,

    pub(crate) controller_epoch: NonZeroU64,

    pub(crate) phase: Phase,

    // What the worker last reported in the session before this one, until it
    // reports in this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) previous: Option<Report>,
}

fn execution_pending(error: Error) -> Error {
    if error.category() == Category::Conflict {
        Error::busy("worker execution session requires reconnection or a fresh heartbeat")
            .with_source(error)
    } else {
        error
    }
}

fn load(connection: &Connection, node: NodeId) -> Result<Option<Stored>> {
    Ok(records::get(connection, WORKER_SESSION_BY_NODE, [node])?)
}

pub(crate) fn save(connection: &Connection, node: NodeId, stored: &Stored) -> Result<()> {
    records::execute(
        connection,
        PUT_WORKER_SESSION,
        params![node, records::encode(stored)?],
    )?;
    Ok(())
}

pub fn check_epoch(connection: &Connection, epoch: NonZeroU64) -> Result<()> {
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
        connection: &Connection,
        peer: &PeerDigest,
        session: WorkerSession,
        epoch: NonZeroU64,
        now: UnixMillis,
    ) -> Result<(MemberInfo, Stored)> {
        check_epoch(connection, epoch)?;
        let member = authorize(connection, peer, now, Role::Worker)?;
        if session.node != member.node {
            return Err(Error::denied("worker session belongs to another node"));
        }

        let stored = load(connection, member.node)?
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

    pub fn with_execution<T>(
        &mut self,
        peer: &PeerDigest,
        session: WorkerSession,
        epoch: NonZeroU64,
        now: Moment,
        action: impl FnOnce(&Report) -> Result<T>,
    ) -> Result<T> {
        self.with_attachment_execution(peer, session, epoch, None, now, action)
    }

    pub fn with_attachment_execution<T>(
        &mut self,
        peer: &PeerDigest,
        session: WorkerSession,
        epoch: NonZeroU64,
        proxy: Option<&Plan>,
        now: Moment,
        action: impl FnOnce(&Report) -> Result<T>,
    ) -> Result<T> {
        let tx = self.connection.write()?;
        let (_, stored) =
            Self::authorize_session(&self.identity, &tx, peer, session, epoch, now.wall)
                .map_err(execution_pending)?;
        if let Some(proxy) = proxy {
            relay::check(&tx, proxy, now)?;
        }

        let Phase::Connected { last: Some(last) } = &stored.phase else {
            return Err(Error::busy(
                "worker must publish a fresh heartbeat before execution requests",
            ));
        };
        let fresh = now
            .boot_ms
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

    pub fn next_controller_epoch(&mut self) -> Result<NonZeroU64> {
        let tx = self.connection.write()?;
        let epoch = controller_epoch(&tx)?
            .checked_add(1)
            .filter(|epoch| i64::try_from(*epoch).is_ok())
            .and_then(NonZeroU64::new)
            .ok_or_else(|| Error::internal("controller incarnation counter exhausted"))?;
        records::execute(&tx, UPDATE_CONTROLLER_EPOCH, [epoch])?;
        tx.commit()?;
        Ok(epoch)
    }

    pub fn connect(
        &mut self,
        peer: &PeerDigest,
        request: &Connect,
        epoch: NonZeroU64,
        now: Moment,
    ) -> Result<Connected> {
        protocol(request.protocol)?;
        if !generation_fits(request.agent) {
            return Err(Error::invalid(
                "worker incarnation generation exceeds its supported range",
            ));
        }

        if request.last_controller_epoch > epoch.get() {
            return Err(Error::conflict(
                "controller incarnation is older than the worker's retained history",
            ));
        }

        let tx = self.connection.write()?;
        check_epoch(&tx, epoch)?;
        let member = authorize(&tx, peer, now.wall, Role::Worker)?;
        let connected = Connected {
            protocol: versions::CLUSTER_PROTOCOL,
            session: Self::worker_session(&self.identity, member.node, request.agent, epoch),
        };
        let mut previous = None;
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

            if let Phase::Connected { last } = stored.phase {
                previous = last.map(|last| last.report).or(stored.previous);
            }
        }

        save(
            &tx,
            member.node,
            &Stored {
                agent: request.agent,
                boot_id: request.boot_id,
                controller_epoch: epoch,
                phase: Phase::Connected { last: None },
                previous,
            },
        )?;
        tx.commit()?;
        Ok(connected)
    }

    // `leases` are the attempts that may run on, read before this. A leader that
    // was replaced since fails to commit and renews none, and neither does the
    // answer to a repeated heartbeat, which has no commit behind it.
    pub fn heartbeat(
        &mut self,
        peer: &PeerDigest,
        request: &Heartbeat,
        epoch: NonZeroU64,
        now: Moment,
        leases: Vec<AttemptId>,
        ending: Option<Vec<AttemptId>>,
    ) -> Result<Ack> {
        protocol(request.protocol)?;
        let tx = self.connection.write()?;
        let (member, mut stored) =
            Self::authorize_session(&self.identity, &tx, peer, request.session, epoch, now.wall)?;
        Self::check_report(
            &self.identity,
            &tx,
            peer,
            &member,
            &stored,
            &request.report,
            now.wall,
        )?;
        let Phase::Connected { last } = &stored.phase else {
            return Err(Error::conflict("worker incarnation was closed"));
        };
        let sha = ContentDigest::of(&serde_json::to_vec(request)?);
        let repeated = if let Some(last) = last {
            poll::repeated(last.sequence, &last.sha, request.sequence, &sha, "worker")?
        } else {
            poll::first_sequence(request.sequence, "worker")?;
            false
        };
        if repeated {
            return Ok(Ack::new(
                request.session,
                request.sequence,
                controllers(&tx)?,
            ));
        }

        stored.phase = Phase::Connected {
            last: Some(Receipt {
                sequence: request.sequence,
                sha,
                seen_ms: now.boot_ms,
                report: request.report.clone(),
            }),
        };
        stored.previous = None;
        save(&tx, member.node, &stored)?;
        let controllers = controllers(&tx)?;
        tx.commit()?;
        Ok(Ack {
            leases,
            ending,
            ..Ack::new(request.session, request.sequence, controllers)
        })
    }

    fn check_report(
        identity: &Identity,
        connection: &Connection,
        peer: &PeerDigest,
        member: &MemberInfo,
        stored: &Stored,
        report: &Report,
        now: UnixMillis,
    ) -> Result<()> {
        if let Some(Ingress::Libp2p {
            peer: transport_peer,
            ..
        }) = report.ingress
        {
            let binding = authorize_peer(connection, identity.info.id, transport_peer, peer, now)?;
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

    pub fn disconnect(
        &mut self,
        peer: &PeerDigest,
        request: &Disconnect,
        epoch: NonZeroU64,
        now: Moment,
    ) -> Result<Ack> {
        protocol(request.protocol)?;
        let tx = self.connection.write()?;
        let (member, mut stored) =
            Self::authorize_session(&self.identity, &tx, peer, request.session, epoch, now.wall)?;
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

    pub fn list_nodes(&self, now: Moment) -> Result<Vec<Node>> {
        self.members(accepted_epoch(&self.connection)?, now)
    }

    // The same for a leader that `epoch` names, which fails once another took
    // over.
    pub fn list_nodes_in(&self, epoch: NonZeroU64, now: Moment) -> Result<Vec<Node>> {
        check_epoch(&self.connection, epoch)?;
        self.members(epoch, now)
    }

    pub fn node(&self, id: NodeId, now: Moment) -> Result<Option<Node>> {
        // Before the first leadership no worker has a session to observe.
        let epoch = NonZeroU64::new(controller_epoch(&self.connection)?).unwrap_or(NonZeroU64::MIN);
        Ok(self
            .members(epoch, now)?
            .into_iter()
            .find(|node| node.id == id))
    }

    fn members(&self, epoch: NonZeroU64, now: Moment) -> Result<Vec<Node>> {
        let members = records::rows(&self.connection, LIST_MEMBERS, [], |r| {
            Ok((
                r.get::<_, NodeId>(0)?,
                r.get::<_, Role>(1)?,
                r.get::<_, bool>(2)?,
                r.get::<_, bool>(3)?,
                r.get::<_, String>(4)?,
            ))
        })?;
        let restored = records::exists(&self.connection, RESTORED, [])?;
        let mut result = Vec::new();
        for (id, role, revoked, adopted, marks) in members {
            let mut node = Node {
                returning: false,
                adopted,
                awaited: false,
                loss: None,
                back_by: None,
                draining: false,
                lost: false,
                id,
                role,
                marks: records::decode(&marks)?,
                availability: Availability::NeverConnected,
                agent: None,
                controller_epoch: None,
                last_sequence: None,
                observation_age_ms: None,
                report: None,
            };
            if let Some(stored) = load(&self.connection, id)? {
                observe(&mut node, stored, epoch, now);
            }

            node.awaited = restored
                && role == Role::Worker
                && node
                    .controller_epoch
                    .map_or(adopted, |seen| era(seen) < era(epoch));
            if revoked {
                node.availability = Availability::Revoked;
                node.awaited = false;
            }

            result.push(node);
        }
        Ok(result)
    }
}

fn observe(node: &mut Node, stored: Stored, epoch: NonZeroU64, now: Moment) {
    node.agent = Some(stored.agent);
    node.controller_epoch = Some(stored.controller_epoch);
    node.availability = Availability::Offline;
    let (connected, last) = match stored.phase {
        Phase::Connected { last } => (true, last),
        Phase::Disconnected { last, .. } => (false, last),
    };
    let Some(last) = last else {
        node.returning = connected && stored.previous.is_some();
        node.report = stored.previous;
        return;
    };
    let age = if stored.controller_epoch == epoch {
        now.boot_ms.checked_sub(last.seen_ms)
    } else {
        None
    };
    if connected && age.is_some_and(|v| v < LIVE_MS) {
        node.availability = Availability::Online;
    }

    node.returning = connected && node.availability != Availability::Online;
    node.observation_age_ms = age;
    node.last_sequence = Some(last.sequence);
    node.report = Some(last.report);
}
