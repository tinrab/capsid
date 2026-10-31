//! Ephemeral, attempt-bound channels independent of durable execution delivery.

use super::sessions::Session;
#[cfg(test)]
use crate::domain::Runtime;
#[cfg(test)]
use crate::node::Capacity;
use crate::{
    domain::{
        AttemptId, DesiredState, InstanceId, NodeId, WorkspaceAttachmentId, WorkspaceGrantId,
    },
    host,
    node::{Capability, Inspection},
    remote_management::Desired,
    store::ControllerStore,
};
use serde::{Deserialize, Serialize};
#[cfg(test)]
use std::collections::BTreeSet;
use std::{
    collections::{BTreeMap, HashSet},
    future::Future,
    io,
    num::NonZeroU16,
    path::Path,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
    task::Context,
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
const GLOBAL_LIMIT: usize = 32;
const NODE_LIMIT: usize = 8;
const PENDING_TTL: Duration = Duration::from_secs(4);
/// Bound on worker-side preparation after a claim, including guest command admission.
pub(super) const PREPARE_TTL: Duration = Duration::from_secs(30);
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
    WorkspaceClient {
        request_id: String,
        action: cell_protocol::GuestAction,
    },
    WorkspaceStorage {
        request: cell_protocol::workspace::StorageRequest,
    },
    WorkspaceData {
        attachment: WorkspaceAttachmentId,
        id: WorkspaceGrantId,
        grant: cell_protocol::workspace::GrantSpec,
    },
    Tcp {
        port: NonZeroU16,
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
    /// The worker capability this operation needs beyond execution.
    fn capability(&self) -> Option<Capability> {
        match self {
            Self::Copy { .. } => Some(Capability::RemoteCopy),
            Self::ManagedCopy { .. } => Some(Capability::Management),
            Self::WorkspaceStorage { .. } => Some(Capability::WorkspaceStorage),
            Self::WorkspaceData { .. } | Self::WorkspaceClient { .. } => {
                Some(Capability::WorkspaceData)
            }
            _ => None,
        }
    }

    pub(super) fn is_data(&self) -> bool {
        matches!(self, Self::WorkspaceData { .. })
    }
    pub(super) fn access(&self) -> Access {
        match self {
            Self::WorkspaceData { attachment, id, .. } => Access::WorkspaceData {
                attachment: *attachment,
                grant: *id,
            },
            Self::WorkspaceStorage { .. } => Access::WorkspaceStorage,
            Self::WorkspaceClient { .. } => Access::WorkspaceClient,
            Self::Tcp { port } => Access::Tcp(*port),
            Self::Logs { .. } => Access::Logs,
            Self::ManagedCopy { .. } => Access::Management,
            _ => Access::Application,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    WorkspaceData {
        attachment: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
    },
    WorkspaceStorage,
    WorkspaceClient,
    Tcp(NonZeroU16),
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
    // Set once a worker holds transport for this ticket. Workers prepare only after it.
    claimed: bool,
    response: Option<oneshot::Sender<io::Result<DuplexStream>>>,
    cancel: CancellationToken,
}

#[derive(Default)]
pub(crate) struct Broker {
    data: OnceLock<Arc<tokio::sync::Semaphore>>,
    data_grants: Arc<Mutex<HashSet<WorkspaceGrantId>>>,
    entries: Mutex<BTreeMap<Uuid, Entry>>,
    pub(crate) tasks: TaskTracker,
    stop: CancellationToken,
}

pub(crate) struct DataPermit {
    _permit: tokio::sync::OwnedSemaphorePermit,
    grants: Arc<Mutex<HashSet<WorkspaceGrantId>>>,
    grant: WorkspaceGrantId,
}
impl Drop for DataPermit {
    fn drop(&mut self) {
        if let Ok(mut grants) = self.grants.lock() {
            grants.remove(&self.grant);
        }
    }
}

#[derive(Serialize)]
pub(crate) struct Usage {
    controller_streams: usize,
    delegated_streams: usize,
    pending: usize,
    active: usize,
    global_limit: usize,
    per_worker_limit: usize,
    workspace_data: usize,
    workspace_data_pending: usize,
    workspace_data_global_limit: usize,
    workspace_data_per_worker_limit: usize,
}

pub(super) struct Claimed {
    pub target: Target,
    pub access: Access,
    pub response: oneshot::Sender<io::Result<DuplexStream>>,
    pub cancel: CancellationToken,
}

pub(crate) struct Channel {
    stream: DuplexStream,
    cancelled: Pin<Box<WaitForCancellationFutureOwned>>,
    _registration: Registration,
}
impl tokio::io::AsyncRead for Channel {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.cancelled.as_mut().poll(cx).is_ready() {
            return std::task::Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        Pin::new(&mut this.stream).poll_read(cx, buffer)
    }
}
impl tokio::io::AsyncWrite for Channel {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.cancelled.as_mut().poll(cx).is_ready() {
            return std::task::Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        Pin::new(&mut this.stream).poll_write(cx, bytes)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> std::task::Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }
    fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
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
    pub(crate) fn data_permit(&self, grant: WorkspaceGrantId) -> io::Result<DataPermit> {
        let permit = Arc::clone(self.data.get_or_init(|| {
            Arc::new(tokio::sync::Semaphore::new(
                crate::workspace::data::GLOBAL_LIMIT,
            ))
        }))
        .try_acquire_owned()
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "workspace data capacity is unavailable",
            )
        })?;
        let mut grants = self
            .data_grants
            .lock()
            .map_err(|_| io::Error::other("workspace data admission is unavailable"))?;
        if !grants.insert(grant) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "workspace grant already has an owned data stream",
            ));
        }
        Ok(DataPermit {
            _permit: permit,
            grants: Arc::clone(&self.data_grants),
            grant,
        })
    }
    pub(crate) fn usage(&self) -> io::Result<Usage> {
        let entries = self
            .entries
            .lock()
            .map_err(|_| io::Error::other("attachment broker lock is unavailable"))?;
        let pending = entries
            .values()
            .filter(|e| {
                !e.ticket.operation.is_data()
                    && (e.response.is_some()
                        || e.direct
                            .as_ref()
                            .is_some_and(|d| d.claim == direct::ClaimState::Pending))
            })
            .count();
        Ok(Usage {
            controller_streams: entries
                .values()
                .filter(|e| e.direct.is_none() && !e.ticket.operation.is_data())
                .count(),
            delegated_streams: entries.values().filter(|e| e.direct.is_some()).count(),
            pending,
            active: entries
                .values()
                .filter(|e| !e.ticket.operation.is_data())
                .count()
                - pending,
            global_limit: GLOBAL_LIMIT,
            per_worker_limit: NODE_LIMIT,
            workspace_data: entries
                .values()
                .filter(|e| e.ticket.operation.is_data())
                .count(),
            workspace_data_pending: entries
                .values()
                .filter(|e| e.ticket.operation.is_data() && e.response.is_some())
                .count(),
            workspace_data_global_limit: crate::workspace::data::GLOBAL_LIMIT,
            workspace_data_per_worker_limit: crate::workspace::data::NODE_LIMIT,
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
            if self.stop.is_cancelled() || at_capacity(&entries, target.node, operation.is_data()) {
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
                    claimed: false,
                    response: Some(response),
                    cancel: cancel.clone(),
                },
            );
        }
        let registration = Registration {
            broker: Arc::clone(self),
            id,
        };
        let mut receive = receive;
        let stream = match tokio::time::timeout(PENDING_TTL, &mut receive).await {
            Ok(result) => result,
            Err(_) => {
                // Expiry makes a late claim fail, so an unclaimed ticket never starts.
                if !self.claimed(id)? {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "remote attachment capacity is unavailable; the operation was not started",
                    ));
                }
                tokio::time::timeout(PREPARE_TTL, receive).await.map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        "remote attachment timed out; command outcome may be uncertain; retry only with the same attempt and request ID",
                    )
                })?
            }
        }
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "remote attachment closed before preparation was reported; command outcome may be uncertain",
            )
        })??;
        Ok(Channel {
            stream,
            cancelled: Box::pin(cancel.cancelled_owned()),
            _registration: registration,
        })
    }

    /// Offer `session` its tickets, skipping operations its worker did not
    /// report it can serve.
    pub(super) fn poll(&self, session: Session, worker: &Inspection) -> io::Result<Vec<u8>> {
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| io::Error::other("attachment broker lock is unavailable"))?;
        let now = Instant::now();
        let mut tickets = Vec::new();
        let mut bytes = 2usize;
        // Control tickets are offered first even while data admission is busy.
        for data in [false, true] {
            for entry in entries.values_mut() {
                if entry.ticket.operation.is_data() != data
                    || entry.direct.is_some()
                    || entry
                        .ticket
                        .operation
                        .capability()
                        .is_some_and(|required| !worker.has(required))
                    || entry.ticket.target.node != session.node
                    || entry.deadline <= now
                    || entry.response.is_none()
                    || entry.session.is_some_and(|old| old != session)
                {
                    continue;
                }
                let size = serde_json::to_vec(&entry.ticket)
                    .map_err(io::Error::other)?
                    .len()
                    + 1;
                if bytes + size > super::BODY_LIMIT {
                    continue;
                }
                bytes += size;
                entry.session = Some(session);
                tickets.push(entry.ticket.clone());
            }
        }
        serde_json::to_vec(&tickets).map_err(io::Error::other)
    }

    fn claimed(&self, id: Uuid) -> io::Result<bool> {
        let entries = self
            .entries
            .lock()
            .map_err(|_| io::Error::other("attachment broker lock is unavailable"))?;
        Ok(entries.get(&id).is_some_and(|entry| entry.claimed))
    }

    pub(super) fn claim(&self, request: Claim) -> io::Result<Claimed> {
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
        entry.claimed = true;
        Ok(Claimed {
            target: entry.ticket.target.clone(),
            access: entry.ticket.operation.access(),
            response,
            cancel: entry.cancel.clone(),
        })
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

fn at_capacity(entries: &BTreeMap<Uuid, Entry>, node: NodeId, data: bool) -> bool {
    let global = if data {
        crate::workspace::data::GLOBAL_LIMIT
    } else {
        GLOBAL_LIMIT
    };
    let per_node = if data {
        crate::workspace::data::NODE_LIMIT
    } else {
        NODE_LIMIT
    };
    entries
        .values()
        .filter(|entry| entry.ticket.operation.is_data() == data)
        .count()
        >= global
        || entries
            .values()
            .filter(|entry| {
                entry.ticket.operation.is_data() == data && entry.ticket.target.node == node
            })
            .count()
            >= per_node
}

pub(crate) fn ready(store: &ControllerStore, target: &Target, access: Access) -> io::Result<bool> {
    if access == Access::Management {
        let lease = store
            .management_lease(target.attempt)
            .map_err(io::Error::other)?;
        if lease.node != target.node
            || lease.intent.instance != target.instance
            || lease.intent.desired != Desired::Open
            || host::unix_millis()? >= lease.intent.expires_ms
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
            || lease.intent.desired != Desired::Open
            || host::unix_millis()? >= lease.intent.expires_ms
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
    if let Access::WorkspaceData { attachment, grant } = access {
        crate::workspace::data::check_destination(store, target, attachment, grant)?;
    }
    if matches!(
        access,
        Access::WorkspaceStorage | Access::WorkspaceData { .. }
    ) {
        crate::workspace::storage::check_instance(&instance)?;
    }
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
                || instance.desired != DesiredState::Running
                || !(matches!(
                    instance.observed,
                    crate::domain::ObservedState::Running { .. }
                ) || (access == Access::WorkspaceClient
                    && crate::workspace::client_ready(&instance)))))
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
        .any(|n| n.node == node && n.report.has(Capability::Attachments))
    {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::NotConnected,
        "remote attachment requires an online worker with attachment support",
    ))
}

pub(crate) fn require_copy(root: &Path, node: NodeId) -> io::Result<()> {
    if super::dispatch::placement_candidates(root, &Default::default())?
        .iter()
        .any(|n| {
            n.node == node
                && n.report.has(Capability::Attachments)
                && n.report.has(Capability::RemoteCopy)
        })
    {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::NotConnected,
        "remote copy requires an online worker with copy support",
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
/// A worker report with exactly these optional capabilities.
pub(super) fn reporting(capabilities: &[Capability]) -> Inspection {
    Inspection {
        peer_network: None,
        capabilities: capabilities.iter().copied().collect(),
        ingress: None,
        scheduling: None,
        execution_error: None,
        id: NodeId::new(),
        boot_id: "test".into(),
        architecture: "x86_64".into(),
        operating_system: "linux".into(),
        runtimes: BTreeSet::from([Runtime::Firecracker]),
        diagnostic_unjailed: true,
        minimum_isolation: Default::default(),
        capacity: Capacity {
            logical_cpus: 1,
            memory_total_mib: 1024,
            memory_available_mib: 1024,
            storage_total_bytes: 1 << 30,
            storage_available_bytes: 1 << 30,
            gpus: Default::default(),
        },
    }
}

#[cfg(test)]
mod tests;
