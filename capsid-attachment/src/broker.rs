use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use capsid_cluster_protocol::{Claim, relay::Plan};
use capsid_core::{len_u64, sync, units::KIB};
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{
    CallId, NodeId, ProjectId, TicketId, WorkspaceGrantId, api::AttachmentUsage,
    cluster::WorkerSession, function::MAX_STREAM_BYTES,
};
use capsid_placement::node::Report;
use capsid_protocol::GuestResult;
use tokio::{
    io::DuplexStream,
    sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch},
    time,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{
    Access, Channel, Destination, MAX_DATA_STREAMS, MAX_DATA_STREAMS_PER_NODE, MAX_ENTRIES,
    MAX_STREAMS, MAX_STREAMS_PER_NODE, MAX_STREAMS_PER_PROJECT, MAX_TICKET_BYTES, OFFER_INTERVAL,
    Operation, PENDING_TTL, PREPARE_TTL, Registration, Target, Ticket, ticket::MAX_OFFER_BYTES,
};

// How long a worker may take to answer a guest request once its attachment is open.
const REPLY_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) struct Entry {
    pub(crate) direct: Option<Delegated>,

    pub(crate) ticket: Ticket,

    pub(crate) session: Option<WorkerSession>,

    pub(crate) deadline: Instant,

    // When a worker last got the ticket in an answer.
    pub(crate) offered: Option<Instant>,

    // Set once a worker holds transport for this ticket. Workers prepare only after it.
    pub(crate) claimed: bool,

    pub(crate) response: Option<oneshot::Sender<Result<DuplexStream>>>,

    pub(crate) cancel: CancellationToken,
}

// A ticket a worker serves over a direct connection instead of claiming it
// from a poll.
pub(crate) struct Delegated {
    pub(crate) claim: ClaimState,

    pub(crate) limit: Instant,

    pub(crate) plan: Plan,

    // The caller's session or copy permit, until its operation closes.
    pub(crate) slot: Option<Box<dyn Send>>,

    // Dropped with the ticket; see `Held`.
    pub(crate) _scope: Box<dyn Send>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimState {
    Pending,
    Serving,
    Draining,
}

#[derive(Default)]
pub struct Broker {
    data: OnceLock<Arc<Semaphore>>,

    data_grants: Arc<Mutex<HashSet<WorkspaceGrantId>>>,

    pub(crate) entries: Mutex<BTreeMap<TicketId, Entry>>,

    opened: Mutex<HashMap<NodeId, watch::Sender<u64>>>,

    pub tasks: TaskTracker,

    pub(crate) stop: CancellationToken,
}

pub struct DataPermit {
    _permit: OwnedSemaphorePermit,

    grants: Arc<Mutex<HashSet<WorkspaceGrantId>>>,

    grant: WorkspaceGrantId,
}

impl Drop for DataPermit {
    fn drop(&mut self) {
        sync::lock(&self.grants).remove(&self.grant);
    }
}

pub struct Claimed {
    pub target: Destination,

    pub access: Access,

    pub response: oneshot::Sender<Result<DuplexStream>>,

    pub cancel: CancellationToken,
}

impl Broker {
    pub fn data_permit(&self, grant: WorkspaceGrantId) -> Result<DataPermit> {
        let permit = net::admit(
            self.data
                .get_or_init(|| Arc::new(Semaphore::new(MAX_DATA_STREAMS))),
            "workspace data",
        )?;
        let mut grants = sync::lock(&self.data_grants);
        if !grants.insert(grant) {
            return Err(Error::conflict(
                "workspace grant already has an owned data stream",
            ));
        }
        Ok(DataPermit {
            _permit: permit,
            grants: Arc::clone(&self.data_grants),
            grant,
        })
    }

    pub fn usage(&self) -> AttachmentUsage {
        let entries = sync::lock(&self.entries);
        let pending = entries
            .values()
            .filter(|e| {
                !e.ticket.operation.is_data()
                    && (e.response.is_some()
                        || e.direct
                            .as_ref()
                            .is_some_and(|d| d.claim == ClaimState::Pending))
            })
            .count();
        AttachmentUsage {
            controller_streams: entries
                .values()
                .filter(|e| e.direct.is_none() && !e.ticket.operation.is_data())
                .count(),
            delegated_streams: entries.values().filter(|e| e.direct.is_some()).count(),
            pending,
            active: entries
                .values()
                .filter(|e| !e.ticket.operation.is_data() && !e.draining())
                .count()
                - pending,
            draining: entries.values().filter(|e| e.draining()).count(),
            global_limit: MAX_STREAMS,
            per_worker_limit: MAX_STREAMS_PER_NODE,
            workspace_data: entries
                .values()
                .filter(|e| e.ticket.operation.is_data())
                .count(),
            workspace_data_pending: entries
                .values()
                .filter(|e| e.ticket.operation.is_data() && e.response.is_some())
                .count(),
            workspace_data_global_limit: MAX_DATA_STREAMS,
            workspace_data_per_worker_limit: MAX_DATA_STREAMS_PER_NODE,
        }
    }

    // Wakes when a client opens an attachment to the worker.
    pub fn opened(&self, node: NodeId) -> watch::Receiver<u64> {
        sync::lock(&self.opened)
            .entry(node)
            .or_insert_with(|| watch::Sender::new(0))
            .subscribe()
    }

    fn announce(&self, node: NodeId) {
        if let Some(opened) = sync::lock(&self.opened).get(&node) {
            opened.send_modify(|count| *count = count.wrapping_add(1));
        }
    }

    pub async fn open(self: &Arc<Self>, target: Target, operation: Operation) -> Result<Channel> {
        self.open_to(Destination::Attempt(target), operation).await
    }

    // Opens an attachment to what worker `node` serves itself for `project`.
    pub async fn open_worker(
        self: &Arc<Self>,
        project: ProjectId,
        node: NodeId,
        operation: Operation,
    ) -> Result<Channel> {
        self.open_to(Destination::Worker { project, node }, operation)
            .await
    }

    async fn open_to(
        self: &Arc<Self>,
        target: Destination,
        operation: Operation,
    ) -> Result<Channel> {
        if len_u64(serde_json::to_vec(&operation)?.len()) > MAX_TICKET_BYTES {
            return Err(Error::invalid(format!(
                "attachment request exceeds {} KiB",
                MAX_TICKET_BYTES / KIB
            )));
        }

        let (id, node) = (TicketId::new(), target.node());
        let cancel = self.stop.child_token();
        let (response, mut receive) = oneshot::channel();
        {
            let mut entries = sync::lock(&self.entries);
            if self.stop.is_cancelled() || at_capacity(&entries, &target, &operation) {
                return Err(Error::busy("remote attachment capacity is unavailable"));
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
                    offered: None,
                    claimed: false,
                    response: Some(response),
                    cancel: cancel.clone(),
                },
            );
        }

        self.announce(node);
        let registration = Registration {
            broker: Arc::clone(self),
            id,
        };
        let stream = if let Ok(result) = time::timeout(PENDING_TTL, &mut receive).await { result } else {
            // Expiry makes a late claim fail, so an unclaimed ticket never starts.
            if !self.claimed(id) {
                return Err(Error::busy("remote attachment capacity is unavailable; the operation was not started"));
            }
            capsid_host::with_deadline(
                PREPARE_TTL,
                "remote attachment (the command outcome may be uncertain; retry only with the same attempt and request ID)",
                receive,
            ).await?
        }
        .map_err(|error| {
            Error::internal(
                "remote attachment closed before preparation was reported; command outcome may be uncertain",
            )
            .with_source(error)
        })??;
        Ok(Channel::new(stream, &cancel, registration))
    }

    // Opens a control, logs, or result attachment and waits for the guest's answer.
    pub async fn request(
        self: &Arc<Self>,
        target: Target,
        operation: Operation,
    ) -> Result<GuestResult> {
        let waiting = match operation {
            Operation::Control { .. } => "remote command response (its outcome may be uncertain)",
            Operation::Logs { .. } => "remote log response",
            Operation::Result { .. } => "remote result response",
            _ => {
                return Err(Error::internal(
                    "attachment operation does not answer with a guest result",
                ));
            }
        };
        let mut channel = self.open(target, operation).await?;
        capsid_host::with_deadline(REPLY_TIMEOUT, waiting, channel.result()).await?
    }

    // Reads what the worker has of a call's stream past `offset`.
    pub async fn stream(
        self: &Arc<Self>,
        target: Target,
        call: CallId,
        offset: u64,
        wait_ms: u64,
    ) -> Result<Vec<u8>> {
        let operation = Operation::Stream {
            call,
            offset,
            wait_ms,
        };
        let mut channel = self.open(target, operation).await?;
        let mut data = Vec::new();
        loop {
            let frame = capsid_host::with_deadline(
                REPLY_TIMEOUT,
                "remote stream response",
                channel.result(),
            )
            .await??;
            match frame {
                GuestResult::Stream { bytes, .. } if bytes.is_empty() => return Ok(data),
                GuestResult::Stream { offset: at, bytes }
                    if at == offset + len_u64(data.len())
                        && data.len() + bytes.len() <= MAX_STREAM_BYTES =>
                {
                    data.extend(bytes);
                }
                GuestResult::Error { category, message } => {
                    return Err(Error::failure(category, message));
                }
                _ => return Err(Error::unexpected_reply("the worker")),
            }
        }
    }

    pub fn poll(&self, session: WorkerSession, worker: &Report) -> Result<Vec<Ticket>> {
        let mut entries = sync::lock(&self.entries);
        let now = Instant::now();
        let mut tickets = Vec::new();
        let mut bytes = 2_u64;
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
                    || entry.ticket.target.node() != session.node
                    || entry.deadline <= now
                    || entry.response.is_none()
                    || entry.offered.is_some_and(|at| now < at + OFFER_INTERVAL)
                    || entry.session.is_some_and(|old| old != session)
                {
                    continue;
                }

                let size = len_u64(serde_json::to_vec(&entry.ticket)?.len()) + 1;
                if bytes + size > MAX_OFFER_BYTES {
                    continue;
                }

                bytes += size;
                entry.session = Some(session);
                entry.offered = Some(now);
                tickets.push(entry.ticket.clone());
            }
        }
        Ok(tickets)
    }

    fn claimed(&self, id: TicketId) -> bool {
        let entries = sync::lock(&self.entries);
        entries.get(&id).is_some_and(|entry| entry.claimed)
    }

    pub fn claim(&self, request: Claim) -> Result<Claimed> {
        let mut entries = sync::lock(&self.entries);
        let entry = entries
            .get_mut(&request.ticket)
            .ok_or_else(|| Error::denied("unknown or expired attachment ticket"))?;
        if entry.session != Some(request.session)
            || entry.deadline <= Instant::now()
            || entry.ticket.target.node() != request.session.node
        {
            return Err(Error::denied(
                "attachment ticket belongs to another session or has expired",
            ));
        }

        let response = entry
            .response
            .take()
            .ok_or_else(|| Error::denied("attachment ticket already claimed"))?;
        entry.claimed = true;
        Ok(Claimed {
            target: entry.ticket.target.clone(),
            access: entry.ticket.operation.access(),
            response,
            cancel: entry.cancel.clone(),
        })
    }

    // Ends every attachment to a revoked node, open or still pending; the
    // node's sessions can no longer claim or serve them.
    pub fn revoke_node(&self, node: NodeId) {
        sync::lock(&self.entries).retain(|_, entry| {
            let keep = entry.ticket.target.node() != node;
            if !keep {
                entry.cancel.cancel();
            }
            keep
        });
    }

    pub async fn shutdown(&self) {
        self.stop.cancel();
        {
            let mut entries = sync::lock(&self.entries);
            entries.clear();
        }

        self.tasks.close();
        self.tasks.wait().await;
    }

    pub async fn stopped(&self) {
        self.stop.cancelled().await;
    }
}

impl Entry {
    // A draining ticket has finished its work and only keeps ownership until
    // its TLS tail is flushed, so it holds no stream capacity.
    fn draining(&self) -> bool {
        self.direct
            .as_ref()
            .is_some_and(|direct| direct.claim == ClaimState::Draining)
    }
}

pub(crate) fn at_capacity(
    entries: &BTreeMap<TicketId, Entry>,
    target: &Destination,
    operation: &Operation,
) -> bool {
    let data = operation.is_data();
    let (global, per_node) = if data {
        (MAX_DATA_STREAMS, MAX_DATA_STREAMS_PER_NODE)
    } else {
        (MAX_STREAMS, MAX_STREAMS_PER_NODE)
    };
    let held = entries
        .values()
        .filter(|entry| !entry.draining() && entry.ticket.operation.is_data() == data);
    entries.len() >= MAX_ENTRIES
        || held.clone().count() >= global
        || held
            .clone()
            .filter(|entry| entry.ticket.target.node() == target.node())
            .count()
            >= per_node
        || !data
            && held
                .filter(|entry| {
                    entry.ticket.target.node() == target.node()
                        && entry.ticket.target.project() == target.project()
                })
                .count()
                >= MAX_STREAMS_PER_PROJECT
}

#[cfg(feature = "testing")]
impl Broker {
    pub fn ticket_cancel(&self, ticket: TicketId) -> Option<CancellationToken> {
        sync::lock(&self.entries)
            .get(&ticket)
            .map(|entry| entry.cancel.clone())
    }

    pub fn ticket_deadline(&self, ticket: TicketId) -> Option<Instant> {
        sync::lock(&self.entries)
            .get(&ticket)
            .map(|entry| entry.deadline)
    }

    pub fn expire_ticket(&self, ticket: TicketId) -> bool {
        sync::lock(&self.entries)
            .get_mut(&ticket)
            .map(|entry| entry.deadline = Instant::now())
            .is_some()
    }
}
