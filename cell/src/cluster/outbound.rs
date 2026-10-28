//! Worker-initiated data connections preserve the existing end-to-end worker protocols.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{Endpoint, registry::Registry, sessions::Session};
use crate::domain::{AgentTag, NodeId};

pub(crate) mod multiplex;
mod relay;
mod worker;
pub(super) use relay::accept;
pub(super) use worker::Task;
pub(super) use worker::forward;

/// Outbound worker registration protocol, independent of guest networking.
pub const VERSION: u32 = 1;
pub(super) const ALPN: &[u8] = b"cell-worker-outbound-v1";

pub(super) fn configure_socket(socket: &tokio::net::TcpStream) -> io::Result<()> {
    use std::time::Duration;

    let options = socket2::SockRef::from(socket);
    options.set_tcp_nodelay(true)?;
    options.set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(Duration::from_secs(3))
            .with_interval(Duration::from_secs(1))
            .with_retries(3),
    )?;
    // Bound stalled writes as well as idle, silently disconnected peers.
    // TCP_USER_TIMEOUT also bounds failed keepalive probes on Linux.
    options.set_tcp_user_timeout(Some(Duration::from_secs(8)))
}

/// Explicit enrolled relay and the address this worker initiates connections to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelayTarget {
    /// Proxy identity whose server certificate the worker requires.
    pub node: NodeId,
    /// Operator-selected relay address on the cluster network.
    pub endpoint: Endpoint,
}

/// Bounded local diagnostics for the configured outbound worker connection.
#[derive(Debug, Serialize, Deserialize)]
pub struct Status {
    /// Explicitly selected relay identity and endpoint.
    pub relay: RelayTarget,
    /// Relay process incarnation that approved the current connection.
    pub relay_agent: Option<AgentTag>,
    pub(crate) session: Option<Session>,
    /// Whether this process registered its current authenticated session.
    pub connected: bool,
    /// Last bounded connection failure, without credentials.
    pub error: Option<String>,
}

impl FromStr for RelayTarget {
    type Err = io::Error;

    fn from_str(input: &str) -> io::Result<Self> {
        let (node, endpoint) = input.split_once('@').ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "relay requires NODE_ID@IP:PORT",
            )
        })?;
        Ok(Self {
            node: node.parse().map_err(io::Error::other)?,
            endpoint: endpoint.parse()?,
        })
    }
}

/// Worker data connectivity is separate from its outbound controller connection.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "target",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Connectivity {
    /// Management and execution control without a data ingress path.
    #[default]
    ControlOnly,
    /// Bind a private worker listener.
    Direct(Endpoint),
    /// Receive streams through this explicitly enrolled relay.
    Outbound(RelayTarget),
    /// Receive worker data through the explicitly configured host peer runtime.
    Libp2p,
}

impl Connectivity {
    /// Restore the last operator-selected data path. Absence means control only.
    pub fn load(root: &std::path::Path) -> io::Result<Self> {
        match super::private_read(&root.join("worker-connectivity.json")) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Self::ControlOnly),
            result => result,
        }
    }

    pub(super) fn ingress(self) -> bool {
        !matches!(self, Self::ControlOnly)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Registration {
    pub version: u32,
    pub session: Session,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Check {
    pub version: u32,
    pub relay_agent: AgentTag,
    pub endpoint: SocketAddr,
    pub worker_peer: String,
    pub session: Session,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Approval {
    pub version: u32,
    pub relay: NodeId,
    pub relay_agent: AgentTag,
    pub session: Session,
}

/// Validate both identities and their current incarnations in the registry transaction.
pub(super) fn authorize(
    registry: &mut Registry<'_>,
    peer: &str,
    epoch: std::num::NonZeroU64,
    body: &[u8],
) -> io::Result<Vec<u8>> {
    let request: Check = serde_json::from_slice(body).map_err(io::Error::other)?;
    if request.version != VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unsupported outbound protocol",
        ));
    }
    let member = registry.authenticate_proxy(peer, super::now()?)?;
    let plan = super::proxy::relay::Plan {
        proxy: member.node,
        agent: request.relay_agent,
        peer: peer.to_owned(),
        destination: crate::node::Destination::Tcp {
            endpoint: request.endpoint,
        },
        worker: request.session.node,
        epoch,
    };
    registry.with_attachment_execution(
        &request.worker_peer,
        request.session,
        epoch,
        Some(&plan),
        |report| {
            if !matches!(report.ingress, Some(crate::node::Ingress::Outbound {
                version, relay, endpoint, ..
            }) if version == super::ingress::VERSION && relay == member.node && endpoint == request.endpoint) {
                return Err(io::Error::new(io::ErrorKind::PermissionDenied,
                    "worker did not select this enrolled relay"));
            }
            serde_json::to_vec(&Approval {
                version: VERSION,
                relay: member.node,
                relay_agent: request.relay_agent,
                session: request.session,
            }).map_err(io::Error::other)
        },
    )
}

struct Entry {
    id: Uuid,
    session: Session,
    handle: multiplex::Handle,
    stop: CancellationToken,
}

/// One shared connection registry. Locks protect handles and never cross an await.
#[derive(Default)]
pub(super) struct Pool(Mutex<BTreeMap<NodeId, Entry>>);

pub(super) struct RegistrationOwner {
    pool: Arc<Pool>,
    node: NodeId,
    id: Uuid,
    pub stop: CancellationToken,
}

impl Drop for RegistrationOwner {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Ok(mut entries) = self.pool.0.lock()
            && entries
                .get(&self.node)
                .is_some_and(|entry| entry.id == self.id)
        {
            entries.remove(&self.node);
        }
    }
}

impl Pool {
    pub(super) fn register(
        self: &Arc<Self>,
        session: Session,
        handle: multiplex::Handle,
    ) -> io::Result<RegistrationOwner> {
        let mut entries = self
            .0
            .lock()
            .map_err(|_| io::Error::other("outbound registry unavailable"))?;
        if let Some(previous) = entries.get(&session.node) {
            if previous.session.controller_epoch > session.controller_epoch
                || previous.session.controller_epoch == session.controller_epoch
                    && previous.session.agent.generation > session.agent.generation
                || previous.session.controller_epoch == session.controller_epoch
                    && previous.session.agent.generation == session.agent.generation
                    && previous.session.agent != session.agent
                || previous.session == session && !previous.handle.closed()
            {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "worker connection is stale or already registered",
                ));
            }
            previous.stop.cancel();
        } else if entries.len() >= 32 {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "outbound worker capacity exhausted",
            ));
        }
        let id = Uuid::new_v4();
        let stop = CancellationToken::new();
        entries.insert(
            session.node,
            Entry {
                id,
                session,
                handle,
                stop: stop.clone(),
            },
        );
        Ok(RegistrationOwner {
            pool: Arc::clone(self),
            node: session.node,
            id,
            stop,
        })
    }

    pub(super) fn connection(&self, node: NodeId) -> io::Result<multiplex::Handle> {
        let entries = self
            .0
            .lock()
            .map_err(|_| io::Error::other("outbound registry unavailable"))?;
        entries
            .get(&node)
            .filter(|entry| !entry.handle.closed() && !entry.stop.is_cancelled())
            .map(|entry| entry.handle.clone())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotConnected,
                    "outbound worker is not connected",
                )
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::num::NonZeroU64;

    fn session() -> Session {
        Session {
            node: NodeId::new(),
            agent: AgentTag {
                id: crate::domain::AgentId::new(),
                generation: NonZeroU64::MIN,
            },
            controller_epoch: NonZeroU64::MIN,
        }
    }

    #[test]
    fn test_replaced_connection_cleanup_cannot_remove_its_successor() -> io::Result<()> {
        let pool = Arc::new(Pool::default());
        let selected = session();
        let (handle, _, _driver) = multiplex::channel();
        let original = pool.register(selected, handle.clone())?;
        assert_eq!(
            pool.register(selected, handle.clone())
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::AlreadyExists)
        );
        let mut impostor = selected;
        impostor.agent.id = crate::domain::AgentId::new();
        assert!(pool.register(impostor, handle.clone()).is_err());
        let mut next = selected;
        next.agent.generation =
            NonZeroU64::new(2).ok_or_else(|| io::Error::other("invalid generation"))?;
        let successor = pool.register(next, handle.clone())?;
        assert!(original.stop.is_cancelled());
        drop(original);
        assert!(pool.connection(selected.node).is_ok());
        assert!(pool.register(selected, handle).is_err());
        drop(successor);
        assert_eq!(
            pool.connection(selected.node)
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::NotConnected)
        );
        Ok(())
    }

    #[test]
    fn test_worker_session_capacity_is_reclaimed_after_disconnect() -> io::Result<()> {
        let pool = Arc::new(Pool::default());
        let mut owners = Vec::new();
        let mut drivers = Vec::new();
        for _ in 0..32 {
            let (handle, _, driver) = multiplex::channel();
            drivers.push(driver);
            owners.push(pool.register(session(), handle)?);
        }
        let (handle, _, _driver) = multiplex::channel();
        let selected = session();
        assert_eq!(
            pool.register(selected, handle.clone())
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::WouldBlock)
        );
        owners.pop();
        let _owner = pool.register(selected, handle)?;
        assert!(pool.connection(selected.node).is_ok());
        Ok(())
    }
}
