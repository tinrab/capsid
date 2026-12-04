use std::{
    any::Any,
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex, OnceLock},
    time::Instant,
};

use capsid_model::{NodeId, WorkspaceGrantId, cluster::WorkerSession};
use capsid_store::node::Report;
use serde::{Deserialize, Serialize};
use tokio::{io::DuplexStream, sync::oneshot};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use super::{Access, Channel, MAX_ENTRIES, MAX_STREAMS, MAX_STREAMS_PER_NODE, MAX_TICKET_BYTES, Operation, PENDING_TTL, PREPARE_TTL, Registration, Target, Ticket};
use capsid_cluster_protocol::Claim;
use capsid_error::{Error, Result};
use crate::workspace::data::{GLOBAL_LIMIT, NODE_LIMIT};

pub(crate) struct Entry {
    pub(crate) direct: Option<Delegated>,
    pub(crate) ticket: Ticket,
    pub(crate) session: Option<WorkerSession>,
    pub(crate) deadline: Instant,
    // Set once a worker holds transport for this ticket. Workers prepare only after it.
    pub(crate) claimed: bool,
    pub(crate) response: Option<oneshot::Sender<Result<DuplexStream>>>,
    pub(crate) cancel: CancellationToken,
}

// A ticket a worker serves over a direct connection instead of claiming it
// from a poll. The cluster's direct-attachment module issues the grant and
// keeps its relay plan and certificate fingerprint in `grant`.
pub(crate) struct Delegated {
    pub(crate) claim: ClaimState,
    pub(crate) limit: Instant,
    pub(crate) grant: Box<dyn Any + Send>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimState {
    Pending,
    Serving,
    Draining,
}

#[derive(Default)]
pub(crate) struct Broker {
    data: OnceLock<Arc<tokio::sync::Semaphore>>,
    data_grants: Arc<Mutex<HashSet<WorkspaceGrantId>>>,
    pub(crate) entries: Mutex<BTreeMap<Uuid, Entry>>,
    pub(crate) tasks: TaskTracker,
    pub(crate) stop: CancellationToken,
}

pub(crate) struct DataPermit {
    _permit: tokio::sync::OwnedSemaphorePermit,
    grants: Arc<Mutex<HashSet<WorkspaceGrantId>>>,
    grant: WorkspaceGrantId,
}

impl Drop for DataPermit {
    fn drop(&mut self) {
        capsid_host::lock(&self.grants).remove(&self.grant);
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AttachmentUsage {
    pub(crate) controller_streams: usize,
    pub(crate) delegated_streams: usize,
    pub(crate) pending: usize,
    pub(crate) active: usize,
    pub(crate) draining: usize,
    pub(crate) global_limit: usize,
    pub(crate) per_worker_limit: usize,
    pub(crate) workspace_data: usize,
    pub(crate) workspace_data_pending: usize,
    pub(crate) workspace_data_global_limit: usize,
    pub(crate) workspace_data_per_worker_limit: usize,
}

pub(crate) struct Claimed {
    pub target: Target,
    pub access: Access,
    pub response: oneshot::Sender<Result<DuplexStream>>,
    pub cancel: CancellationToken,
}

impl Broker {
    pub(crate) fn data_permit(&self, grant: WorkspaceGrantId) -> Result<DataPermit> {
        let permit = Arc::clone(
            self.data
                .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(GLOBAL_LIMIT))),
        )
        .try_acquire_owned()
        .map_err(|_| Error::busy("workspace data capacity is unavailable"))?;
        let mut grants = capsid_host::lock(&self.data_grants);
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

    pub(crate) fn usage(&self) -> Result<AttachmentUsage> {
        let entries = capsid_host::lock(&self.entries);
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
        Ok(AttachmentUsage {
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
            workspace_data_global_limit: GLOBAL_LIMIT,
            workspace_data_per_worker_limit: NODE_LIMIT,
        })
    }

    pub(crate) async fn open(
        self: &Arc<Self>,
        target: Target,
        operation: Operation,
    ) -> Result<Channel> {
        if serde_json::to_vec(&operation)?.len() > MAX_TICKET_BYTES {
            return Err(Error::invalid("attachment request exceeds 32 KiB"));
        }

        let id = Uuid::new_v4();
        let cancel = self.stop.child_token();
        let (response, receive) = oneshot::channel();
        {
            let mut entries = capsid_host::lock(&self.entries);
            if self.stop.is_cancelled() || at_capacity(&entries, target.node, operation.is_data()) {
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
                    return Err(Error::busy("remote attachment capacity is unavailable; the operation was not started"));
                }
                capsid_host::with_deadline(
                    PREPARE_TTL,
                    "remote attachment (the command outcome may be uncertain; retry only with the same attempt and request ID)",
                    receive,
                ).await?
            }
        }
        .map_err(|_| {
            Error::internal(
                "remote attachment closed before preparation was reported; command outcome may be uncertain",
            )
        })??;
        Ok(Channel::new(stream, &cancel, registration))
    }

    pub(crate) fn poll(&self, session: WorkerSession, worker: &Report) -> Result<Vec<Ticket>> {
        let mut entries = capsid_host::lock(&self.entries);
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

                let size = serde_json::to_vec(&entry.ticket)?.len() + 1;
                if bytes + size > MAX_TICKET_BYTES {
                    continue;
                }

                bytes += size;
                entry.session = Some(session);
                tickets.push(entry.ticket.clone());
            }
        }
        Ok(tickets)
    }

    fn claimed(&self, id: Uuid) -> Result<bool> {
        let entries = capsid_host::lock(&self.entries);
        Ok(entries.get(&id).is_some_and(|entry| entry.claimed))
    }

    pub(crate) fn claim(&self, request: Claim) -> Result<Claimed> {
        let mut entries = capsid_host::lock(&self.entries);
        let entry = entries
            .get_mut(&request.ticket)
            .ok_or_else(|| Error::denied("unknown or expired attachment ticket"))?;
        if entry.session != Some(request.session)
            || entry.deadline <= Instant::now()
            || entry.ticket.target.node != request.session.node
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

    pub(crate) async fn shutdown(&self) {
        self.stop.cancel();
        {
            let mut entries = capsid_host::lock(&self.entries);
            entries.clear();
        }

        self.tasks.close();
        self.tasks.wait().await;
    }

    pub(crate) async fn stopped(&self) {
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

pub(crate) fn at_capacity(entries: &BTreeMap<Uuid, Entry>, node: NodeId, data: bool) -> bool {
    let (global, per_node) = if data {
        (GLOBAL_LIMIT, NODE_LIMIT)
    } else {
        (MAX_STREAMS, MAX_STREAMS_PER_NODE)
    };
    let held = entries
        .values()
        .filter(|entry| !entry.draining() && entry.ticket.operation.is_data() == data);
    entries.len() >= MAX_ENTRIES
        || held.clone().count() >= global
        || held
            .filter(|entry| entry.ticket.target.node == node)
            .count()
            >= per_node
}
