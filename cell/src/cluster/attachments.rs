//! Ephemeral, attempt-bound channels independent of durable execution delivery.

use super::sessions::Session;
use crate::{
    domain::{AttemptId, InstanceId, NodeId},
    store::ControllerStore,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    future::Future,
    io,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{io::DuplexStream, sync::oneshot};
use tokio_util::{
    sync::{CancellationToken, WaitForCancellationFutureOwned},
    task::TaskTracker,
};
use uuid::Uuid;

pub(crate) mod direct;
mod tcp;
pub(super) mod worker;
pub(crate) const VERSION: u32 = 1;
pub(crate) const DIRECT_CAPABILITY: u32 = 3;
const GLOBAL_LIMIT: usize = 32;
const NODE_LIMIT: usize = 8;
const PENDING_TTL: Duration = Duration::from_secs(4);
pub(super) const PROTOCOL: &str = "cell-worker-attachment-v1";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Target {
    pub node: NodeId,
    pub instance: InstanceId,
    pub attempt: AttemptId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Operation {
    Tcp {
        port: std::num::NonZeroU16,
    },
    ManagedCopy {
        request_id: String,
        action: cell_protocol::copy::Action,
    },
    Copy {
        request_id: String,
        action: cell_protocol::copy::Action,
    },
    Control {
        request_id: String,
        action: cell_protocol::GuestAction,
    },
    Logs {
        offset: u64,
        serial: bool,
    },
    Attach {
        exec_id: String,
        offset: u64,
    },
}
impl Operation {
    pub(super) fn access(&self) -> Access {
        match self {
            Self::Tcp { port } => Access::Tcp(*port),
            Self::Logs { .. } => Access::Logs,
            Self::ManagedCopy { .. } => Access::Management,
            _ => Access::Application,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    Tcp(std::num::NonZeroU16),
    Application,
    Logs,
    Management,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Ticket {
    pub id: Uuid,
    pub target: Target,
    pub operation: Operation,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Poll {
    pub session: Session,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Claim {
    pub session: Session,
    pub ticket: Uuid,
    pub failure: Option<Failure>,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Failure {
    pub busy: bool,
    pub message: String,
}
impl Failure {
    pub(super) fn error(self) -> io::Error {
        io::Error::new(
            if self.busy {
                io::ErrorKind::AlreadyExists
            } else {
                io::ErrorKind::ConnectionAborted
            },
            self.message,
        )
    }
}

struct Entry {
    direct: Option<direct::EntryState>,
    ticket: Ticket,
    session: Option<Session>,
    deadline: Instant,
    response: Option<oneshot::Sender<io::Result<DuplexStream>>>,
    cancel: CancellationToken,
}

#[derive(Default)]
pub(crate) struct Broker {
    entries: Mutex<BTreeMap<Uuid, Entry>>,
    pub(super) tasks: TaskTracker,
    stop: CancellationToken,
}

#[derive(Serialize)]
pub(crate) struct Usage {
    controller_streams: usize,
    delegated_streams: usize,
    pending: usize,
    active: usize,
    global_limit: usize,
    per_worker_limit: usize,
}

pub(super) struct Claimed {
    pub target: Target,
    pub access: Access,
    pub response: oneshot::Sender<io::Result<DuplexStream>>,
    pub cancel: CancellationToken,
}

pub(crate) struct Channel {
    stream: DuplexStream,
    cancelled: std::pin::Pin<Box<WaitForCancellationFutureOwned>>,
    _registration: Registration,
}
impl tokio::io::AsyncRead for Channel {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.cancelled.as_mut().poll(cx).is_ready() {
            return std::task::Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        std::pin::Pin::new(&mut this.stream).poll_read(cx, buffer)
    }
}
impl tokio::io::AsyncWrite for Channel {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.cancelled.as_mut().poll(cx).is_ready() {
            return std::task::Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        std::pin::Pin::new(&mut this.stream).poll_write(cx, bytes)
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}
struct Registration {
    broker: Arc<Broker>,
    id: Uuid,
}
impl Drop for Registration {
    fn drop(&mut self) {
        if let Ok(mut entries) = self.broker.entries.lock()
            && let Some(entry) = entries.remove(&self.id)
        {
            entry.cancel.cancel();
        }
    }
}

impl Broker {
    pub(crate) fn usage(&self) -> io::Result<Usage> {
        let entries = self
            .entries
            .lock()
            .map_err(|_| io::Error::other("attachment broker lock is unavailable"))?;
        let pending = entries
            .values()
            .filter(|e| e.response.is_some() || e.direct.as_ref().is_some_and(|d| !d.claimed))
            .count();
        Ok(Usage {
            controller_streams: entries.values().filter(|e| e.direct.is_none()).count(),
            delegated_streams: entries.values().filter(|e| e.direct.is_some()).count(),
            pending,
            active: entries.len() - pending,
            global_limit: GLOBAL_LIMIT,
            per_worker_limit: NODE_LIMIT,
        })
    }
    pub(crate) async fn open(
        self: &Arc<Self>,
        target: Target,
        operation: Operation,
    ) -> io::Result<Channel> {
        if serde_json::to_vec(&operation)
            .map_err(io::Error::other)?
            .len()
            > super::BODY_LIMIT
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "attachment request exceeds 32 KiB",
            ));
        }
        let id = Uuid::new_v4();
        let cancel = self.stop.child_token();
        let (response, receive) = oneshot::channel();
        {
            let mut entries = self
                .entries
                .lock()
                .map_err(|_| io::Error::other("attachment broker lock is unavailable"))?;
            if self.stop.is_cancelled()
                || entries.len() >= GLOBAL_LIMIT
                || entries
                    .values()
                    .filter(|e| e.ticket.target.node == target.node)
                    .count()
                    >= NODE_LIMIT
            {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "remote attachment capacity is unavailable",
                ));
            }
            entries.insert(
                id,
                Entry {
                    direct: None,
                    ticket: Ticket {
                        id,
                        target,
                        operation,
                    },
                    session: None,
                    deadline: Instant::now() + PENDING_TTL,
                    response: Some(response),
                    cancel: cancel.clone(),
                },
            );
        }
        let registration = Registration {
            broker: Arc::clone(self),
            id,
        };
        let stream = tokio::time::timeout(PENDING_TTL, receive).await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "remote attachment timed out; command outcome may be uncertain; retry only with the same attempt and request ID"))?
            .map_err(io::Error::other)??;
        Ok(Channel {
            stream,
            cancelled: Box::pin(cancel.cancelled_owned()),
            _registration: registration,
        })
    }

    pub(super) fn poll(
        &self,
        session: Session,
        copy: bool,
        management: bool,
    ) -> io::Result<Vec<u8>> {
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| io::Error::other("attachment broker lock is unavailable"))?;
        let now = Instant::now();
        let tickets: Vec<_> = entries
            .values_mut()
            .filter_map(|entry| {
                if entry.direct.is_some()
                    || (!copy && matches!(entry.ticket.operation, Operation::Copy { .. }))
                    || (!management
                        && matches!(entry.ticket.operation, Operation::ManagedCopy { .. }))
                    || entry.ticket.target.node != session.node
                    || entry.deadline <= now
                    || entry.response.is_none()
                    || entry.session.is_some_and(|old| old != session)
                {
                    return None;
                }
                entry.session = Some(session);
                Some(&entry.ticket)
            })
            .collect();
        serde_json::to_vec(&tickets).map_err(io::Error::other)
    }

    pub(super) fn claim(&self, request: Claim) -> io::Result<Option<Claimed>> {
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| io::Error::other("attachment broker lock is unavailable"))?;
        let entry = entries.get_mut(&request.ticket).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "unknown or expired attachment ticket",
            )
        })?;
        if entry.session != Some(request.session)
            || entry.deadline <= Instant::now()
            || entry.ticket.target.node != request.session.node
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "attachment ticket belongs to another session or has expired",
            ));
        }
        let response = entry.response.take().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "attachment ticket already claimed",
            )
        })?;
        if let Some(failure) = request.failure {
            let _ = response.send(Err(failure.error()));
            return Ok(None);
        }
        Ok(Some(Claimed {
            target: entry.ticket.target.clone(),
            access: entry.ticket.operation.access(),
            response,
            cancel: entry.cancel.clone(),
        }))
    }

    pub(crate) async fn shutdown(&self) {
        self.stop.cancel();
        if let Ok(mut entries) = self.entries.lock() {
            entries.clear();
        }
        self.tasks.close();
        self.tasks.wait().await;
    }

    pub(crate) async fn stopped(&self) {
        self.stop.cancelled().await;
    }
}

pub(crate) fn ready(store: &ControllerStore, target: &Target, access: Access) -> io::Result<bool> {
    if access == Access::Management {
        let lease = store
            .management_lease(target.attempt)
            .map_err(io::Error::other)?;
        if lease.node != target.node
            || lease.intent.instance != target.instance
            || lease.intent.desired != crate::remote_management::Desired::Open
            || crate::host::unix_millis()? >= lease.intent.expires_ms
            || lease.state.released()
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "management attachment no longer belongs to an open grant",
            ));
        }
        return store
            .management_accepted(target.attempt)
            .map_err(io::Error::other);
    }
    check(store, target, access)?;
    Ok(true)
}

pub(crate) fn check(store: &ControllerStore, target: &Target, access: Access) -> io::Result<()> {
    if access == Access::Management {
        let lease = store
            .management_lease(target.attempt)
            .map_err(io::Error::other)?;
        if lease.node != target.node
            || lease.intent.instance != target.instance
            || lease.intent.desired != crate::remote_management::Desired::Open
            || crate::host::unix_millis()? >= lease.intent.expires_ms
            || lease.state.released()
            || !store
                .management_accepted(target.attempt)
                .map_err(io::Error::other)?
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "management attachment no longer belongs to an accepted grant",
            ));
        }
        return Ok(());
    }
    let instance = store
        .get(&target.instance.to_string())
        .map_err(io::Error::other)?;
    if let Access::Tcp(port) = access
        && (!instance
            .spec
            .published_ports
            .iter()
            .any(|declared| declared.guest_port == port)
            || !matches!(instance.observed, crate::domain::ObservedState::Running { application_ready, .. }
                if application_ready || instance.spec.process.readiness.is_none()))
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "TCP attachment requires a declared port and ready application",
        ));
    }
    if instance.worker != Some(target.node)
        || (access != Access::Logs
            && (instance.attempt != target.attempt
                || instance.desired != crate::domain::DesiredState::Running
                || !matches!(
                    instance.observed,
                    crate::domain::ObservedState::Running { .. }
                )))
        || !store
            .execution_attempts(instance.id)
            .map_err(io::Error::other)?
            .iter()
            .any(|a| a.id == target.attempt)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "attachment no longer belongs to the authorized instance and attempt",
        ));
    }
    Ok(())
}

pub(crate) fn require_capability(root: &Path, node: NodeId) -> io::Result<()> {
    if super::dispatch::placement_candidates(root, &Default::default())?
        .iter()
        .any(|n| {
            n.node == node
                && matches!(
                    n.report.attachment_version,
                    Some(VERSION | DIRECT_CAPABILITY)
                )
        })
    {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::NotConnected,
        "remote attachment requires an online worker advertising attachment_version = 1; upgrade or reconnect that agent",
    ))
}

pub(crate) fn require_copy(root: &Path, node: NodeId) -> io::Result<()> {
    if super::dispatch::placement_candidates(root, &Default::default())?
        .iter()
        .any(|n| {
            n.node == node
                && matches!(
                    n.report.attachment_version,
                    Some(VERSION | DIRECT_CAPABILITY)
                )
                && n.report.remote_copy_version == Some(cell_protocol::copy::VERSION)
        })
    {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::NotConnected,
        "remote copy requires an online agent advertising remote_copy_version = 1; upgrade or reconnect that worker",
    ))
}

pub(crate) async fn read<T: serde::de::DeserializeOwned>(channel: &mut Channel) -> io::Result<T> {
    use tokio::io::AsyncReadExt;
    let length = channel.read_u32().await? as usize;
    if length == 0 || length > cell_protocol::MAX_FRAME_BYTES {
        return Err(io::Error::other("invalid remote attachment frame length"));
    }
    let mut bytes = vec![0; length];
    channel.read_exact(&mut bytes).await?;
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}

pub(crate) async fn result(channel: &mut Channel) -> io::Result<cell_protocol::GuestResult> {
    let result: cell_protocol::GuestResult = read(channel).await?;
    result.validate_output()?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroU64;
    type Result = std::result::Result<(), Box<dyn std::error::Error>>;

    fn target() -> Target {
        Target {
            node: NodeId::new(),
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
        }
    }
    fn session(node: NodeId) -> Session {
        Session {
            node,
            agent: crate::domain::AgentTag {
                id: crate::domain::AgentId::new(),
                generation: NonZeroU64::MIN,
            },
            controller_epoch: NonZeroU64::MIN,
        }
    }

    async fn queued(
        broker: &Arc<Broker>,
        target: Target,
    ) -> tokio::task::JoinHandle<io::Result<Channel>> {
        let owner = Arc::clone(broker);
        let task = tokio::spawn(async move {
            owner
                .open(
                    target,
                    Operation::Logs {
                        offset: 0,
                        serial: false,
                    },
                )
                .await
        });
        tokio::task::yield_now().await;
        task
    }

    #[tokio::test]
    async fn tickets_are_node_session_and_expiry_bound_and_claimed_once() -> Result {
        let broker = Arc::new(Broker::default());
        let target = target();
        let selected = session(target.node);
        let task = queued(&broker, target.clone()).await;
        assert_eq!(broker.poll(session(NodeId::new()), true, false)?, b"[]");
        let tickets: Vec<Ticket> = serde_json::from_slice(&broker.poll(selected, true, false)?)?;
        assert_eq!(tickets.len(), 1);
        let id = tickets[0].id;
        assert!(
            broker
                .claim(Claim {
                    session: session(target.node),
                    ticket: id,
                    failure: None
                })
                .is_err()
        );
        assert_eq!(broker.poll(session(target.node), true, false)?, b"[]");
        let claimed = broker
            .claim(Claim {
                session: selected,
                ticket: id,
                failure: None,
            })?
            .ok_or("missing claim")?;
        assert!(
            broker
                .claim(Claim {
                    session: selected,
                    ticket: id,
                    failure: None
                })
                .is_err()
        );
        let (stream, _peer) = tokio::io::duplex(64);
        claimed
            .response
            .send(Ok(stream))
            .map_err(|_| "receiver disappeared")?;
        let channel = task.await??;
        assert_eq!(broker.poll(selected, true, false)?, b"[]");
        drop(channel);
        assert!(broker.entries.lock().map_err(|_| "lock")?.is_empty());
        assert!(claimed.cancel.is_cancelled());
        let expired = queued(&broker, target).await;
        let tickets: Vec<Ticket> = serde_json::from_slice(&broker.poll(selected, true, false)?)?;
        broker
            .entries
            .lock()
            .map_err(|_| "lock")?
            .get_mut(&tickets[0].id)
            .ok_or("missing ticket")?
            .deadline = Instant::now();
        assert!(
            broker
                .claim(Claim {
                    session: selected,
                    ticket: tickets[0].id,
                    failure: None
                })
                .is_err()
        );
        expired.abort();
        let _ = expired.await;
        broker.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn pending_and_active_limits_release_on_cancellation_and_failure_without_affecting_other_nodes()
    -> Result {
        let broker = Arc::new(Broker::default());
        let one = target();
        let mut tasks = Vec::new();
        for _ in 0..NODE_LIMIT {
            tasks.push(queued(&broker, one.clone()).await);
        }
        assert_eq!(
            broker
                .open(
                    one.clone(),
                    Operation::Logs {
                        offset: 0,
                        serial: false
                    }
                )
                .await
                .err()
                .ok_or("expected capacity")?
                .kind(),
            io::ErrorKind::WouldBlock
        );
        let other = queued(&broker, target()).await;
        let selected = session(one.node);
        let tickets: Vec<Ticket> = serde_json::from_slice(&broker.poll(selected, true, false)?)?;
        broker.claim(Claim {
            session: selected,
            ticket: tickets[0].id,
            failure: Some(Failure {
                busy: true,
                message: "blocked".into(),
            }),
        })?;
        tokio::task::yield_now().await;
        assert!(tasks.iter().any(|task| task.is_finished()));
        for task in tasks {
            task.abort();
            let _ = task.await;
        }
        other.abort();
        let _ = other.await;
        assert!(broker.entries.lock().map_err(|_| "lock")?.is_empty());
        broker.shutdown().await;
        assert!(
            broker
                .open(
                    one,
                    Operation::Logs {
                        offset: 0,
                        serial: false
                    }
                )
                .await
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn authoritative_attempt_checks_reject_foreign_nodes_unknown_attempts_and_stopped_execution()
    -> Result {
        use crate::domain::{InstanceSpec, ObservedState, OperationKind, RequestId};
        let directory = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&directory.path().join("controller.db"))?;
        let node = NodeId::new();
        let spec: InstanceSpec = serde_json::from_value(
            serde_json::json!({"name":"remote", "image":"a".repeat(64),"argv":["/bin/true"],"env":{},"resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}}),
        )?;
        let instance = store
            .create_on(RequestId::new(), spec, Some(node))?
            .instance;
        store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
            },
        )?;
        let target = Target {
            node,
            instance: instance.id,
            attempt: instance.attempt,
        };
        check(&store, &target, Access::Application)?;
        assert!(
            check(
                &store,
                &Target {
                    node: NodeId::new(),
                    ..target.clone()
                },
                Access::Application
            )
            .is_err()
        );
        assert!(
            check(
                &store,
                &Target {
                    attempt: AttemptId::new(),
                    ..target.clone()
                },
                Access::Logs
            )
            .is_err()
        );
        store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
        assert!(check(&store, &target, Access::Application).is_err());
        check(&store, &target, Access::Logs)?;
        Ok(())
    }

    #[tokio::test]
    async fn global_capacity_and_command_bytes_are_bounded_before_publication() -> Result {
        let broker = Arc::new(Broker::default());
        let mut tasks = Vec::new();
        for _ in 0..GLOBAL_LIMIT {
            tasks.push(queued(&broker, target()).await);
        }
        let error = broker
            .open(
                target(),
                Operation::Logs {
                    offset: 0,
                    serial: false,
                },
            )
            .await
            .err()
            .ok_or("expected capacity")?;
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        for task in tasks {
            task.abort();
            let _ = task.await;
        }
        let error = broker
            .open(
                target(),
                Operation::Control {
                    request_id: Uuid::new_v4().to_string(),
                    action: cell_protocol::GuestAction::Exec {
                        argv: vec!["x".repeat(super::super::BODY_LIMIT)],
                        overrides: Default::default(),
                    },
                },
            )
            .await
            .err()
            .ok_or("expected byte bound")?;
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(broker.entries.lock().map_err(|_| "lock")?.is_empty());
        broker.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn copy_tickets_do_not_break_an_older_session_polling_for_supported_attachments() -> Result
    {
        let broker = Arc::new(Broker::default());
        let target = target();
        let legacy = session(target.node);
        let modern = session(target.node);
        let owner = Arc::clone(&broker);
        let destination = target.clone();
        let copy = tokio::spawn(async move {
            owner
                .open(
                    destination,
                    Operation::Copy {
                        request_id: Uuid::new_v4().to_string(),
                        action: cell_protocol::copy::Action::Download {
                            path: b"/tmp/test".to_vec(),
                        },
                    },
                )
                .await
        });
        let logs = queued(&broker, target).await;
        let old: Vec<Ticket> = serde_json::from_slice(&broker.poll(legacy, false, false)?)?;
        assert_eq!(old.len(), 1);
        assert!(matches!(old[0].operation, Operation::Logs { .. }));
        let new: Vec<Ticket> = serde_json::from_slice(&broker.poll(modern, true, false)?)?;
        assert_eq!(new.len(), 1);
        assert!(matches!(new[0].operation, Operation::Copy { .. }));
        assert!(
            broker
                .claim(Claim {
                    session: legacy,
                    ticket: new[0].id,
                    failure: None
                })
                .is_err()
        );
        copy.abort();
        logs.abort();
        let _ = copy.await;
        let _ = logs.await;
        broker.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn managed_copy_requires_its_own_capability_before_a_ticket_is_offered() -> Result {
        let broker = Arc::new(Broker::default());
        let target = target();
        let selected = session(target.node);
        let owner = Arc::clone(&broker);
        let task = tokio::spawn(async move {
            owner
                .open(
                    target,
                    Operation::ManagedCopy {
                        request_id: Uuid::new_v4().to_string(),
                        action: cell_protocol::copy::Action::Download {
                            path: b"/tmp/test".to_vec(),
                        },
                    },
                )
                .await
        });
        tokio::task::yield_now().await;
        assert_eq!(broker.poll(selected, true, false)?, b"[]");
        let tickets: Vec<Ticket> = serde_json::from_slice(&broker.poll(selected, true, true)?)?;
        assert_eq!(tickets.len(), 1);
        assert!(matches!(
            tickets[0].operation,
            Operation::ManagedCopy { .. }
        ));
        task.abort();
        let _ = task.await;
        broker.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn authorization_loss_cancels_a_half_open_relay_and_reclaims_its_slot() -> Result {
        let broker = Arc::new(Broker::default());
        let target = target();
        let selected = session(target.node);
        let pending = queued(&broker, target).await;
        let tickets: Vec<Ticket> = serde_json::from_slice(&broker.poll(selected, true, false)?)?;
        let claimed = broker
            .claim(Claim {
                session: selected,
                ticket: tickets[0].id,
                failure: None,
            })?
            .ok_or("missing claim")?;
        let (wire, _worker) = tokio::io::duplex(64);
        claimed
            .response
            .send(Ok(wire))
            .map_err(|_| "receiver disappeared")?;
        let mut channel = pending.await??;
        let (mut frontend, _client) = tokio::io::duplex(64);
        let relay = tokio::spawn(async move {
            tokio::io::copy_bidirectional(&mut channel, &mut frontend).await
        });
        tokio::task::yield_now().await;
        claimed.cancel.cancel();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), relay)
                .await??
                .is_err()
        );
        assert!(broker.entries.lock().map_err(|_| "lock")?.is_empty());
        broker.shutdown().await;
        Ok(())
    }
}
