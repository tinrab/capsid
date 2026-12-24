pub mod delegated;

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_client::Attachment;
use capsid_cluster_protocol::{Call, REQUEST_TIMEOUT, Route, WorkerProtocol, relay::Plan};
use capsid_core::{len_u64, sync};
use capsid_error::{Error, Result};
use capsid_host::net::{SESSION_TTL, read_frame, write_frame};
use capsid_identity::{Info, Purpose, Signatory, Vouched, Voucher};
use capsid_model::{NodeId, TicketId, cluster::WorkerSession, time::UnixMillis, versions};
use capsid_placement::node::NodeAddress;
use capsid_protocol::copy;
use serde::{Deserialize, Serialize};
use tokio::time;
use tokio_rustls::client::TlsStream;

use crate::{
    Access, Broker, ClaimState, Delegated, Destination, Entry, Failure, MAX_TICKET_BYTES,
    Operation, PREPARE_TTL, Target, Ticket, at_capacity,
};

const VOUCHER_TTL: Duration = Duration::from_mins(1);

const DRAIN_GRACE: Duration = Duration::from_secs(3);

const CLAIM_TTL: Duration = Duration::from_secs(10);

const MANAGED_CLAIM_TTL: Duration = Duration::from_secs(45);

const REAP_INTERVAL: Duration = Duration::from_millis(500);

// A valid check may use the full control request budget after its polling delay.
const SERVING_TTL: Duration = REQUEST_TIMEOUT.saturating_add(Duration::from_secs(2));

// What a client needs to reach a worker for one operation.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delegation {
    pub version: u32,

    pub cluster: Info,

    pub destination: NodeAddress,

    pub voucher: Voucher,
}

// What the voucher of a delegation allows: one operation, over the proxy that
// connects to the worker for the client.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectAttachment {
    pub proxy: NodeId,

    pub ticket: Ticket,
}

impl Vouched for DirectAttachment {
    const PURPOSE: Purpose = Purpose::Attachment;
}

impl Delegation {
    pub fn open(&self) -> Result<DirectAttachment> {
        if self.version != versions::CLUSTER_PROTOCOL {
            return Err(Error::unsupported(
                "the controller delegates attachments in another version",
            ));
        }

        self.destination.validate()?;
        Ok(self
            .voucher
            .open(&self.cluster, None, UnixMillis::now())?
            .grant)
    }
}

// What a delegated ticket keeps alive. The slot is the caller's session or
// copy permit, released once the client's operation closes; the scope, such
// as a management lease, lasts until the closed response drains.
pub struct Held {
    pub slot: Box<dyn Send>,

    pub scope: Box<dyn Send>,
}

impl Held {
    pub fn slot(slot: impl Send + 'static) -> Self {
        Self {
            slot: Box::new(slot),
            scope: Box::new(()),
        }
    }
}

// What the broker keeps for a delegated ticket in `Delegated::grant`.
pub(crate) struct Grant {
    plan: Plan,

    slot: Option<Box<dyn Send>>,

    _scope: Box<dyn Send>,
}

capsid_core::named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Action {
        Claim = "claim",
        Check = "check",
        Close = "close",
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectRequest {
    pub session: WorkerSession,

    pub ticket: TicketId,

    pub action: Action,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reply {
    pub ready: bool,
}

impl Call for DirectRequest {
    type Reply = Reply;

    fn route(&self) -> Route {
        Route::DirectAttachment
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Handshake {
    pub failure: Option<Failure>,
}

fn entry_state<'a>(entry: &'a Entry, request: &DirectRequest) -> Result<&'a Grant> {
    let state = entry
        .direct
        .as_ref()
        .ok_or_else(|| Error::denied("ticket does not authorize direct attachment"))?;
    let grant = &state.grant;
    if entry.deadline <= Instant::now()
        || entry.ticket.target.node() != request.session.node
        || entry
            .session
            .is_some_and(|session| session != request.session)
    {
        return Err(Error::denied(
            "attachment grant differs from its worker, session, or deadline",
        ));
    }
    Ok(grant)
}

// How long a delegated ticket may wait for its claim, and how long the claimed
// attachment may run.
fn windows(operation: &Operation) -> (Duration, Duration) {
    match operation {
        Operation::ManagedCopy { .. } => (MANAGED_CLAIM_TTL, copy::TRANSFER_TIMEOUT),
        Operation::Copy { action, .. } => (CLAIM_TTL, action.deadline()),
        _ => (CLAIM_TTL, SESSION_TTL),
    }
}

impl Broker {
    pub fn delegate(
        self: &Arc<Self>,
        cluster: Info,
        signatory: &Signatory,
        plan: Plan,
        target: Target,
        operation: Operation,
        held: Held,
    ) -> Result<Delegation> {
        let operation_bytes = serde_json::to_vec(&operation)?;
        if len_u64(operation_bytes.len()) > MAX_TICKET_BYTES || target.node != plan.worker {
            return Err(Error::invalid(
                "invalid attachment operation size or worker",
            ));
        }

        let ticket = Ticket {
            id: TicketId::new(),
            target: Destination::Attempt(target),
            operation,
        };
        // Nobody shows a certificate with it: the worker asks the leader about
        // the ticket, which one caller can claim once.
        let attachment = DirectAttachment {
            proxy: plan.proxy,
            ticket: ticket.clone(),
        };
        let voucher = signatory.sign(attachment, Vec::new(), UnixMillis::now(), VOUCHER_TTL)?;
        let delegation = Delegation {
            version: versions::CLUSTER_PROTOCOL,
            cluster,
            destination: plan.destination,
            voucher,
        };
        let id = ticket.id;
        let mut entries = sync::lock(&self.entries);
        if self.stop.is_cancelled() || at_capacity(&entries, &ticket.target, &ticket.operation) {
            return Err(Error::busy("remote attachment capacity is unavailable"));
        }

        let (pending, lifetime) = windows(&ticket.operation);
        let limit = Instant::now() + lifetime;
        entries.insert(
            id,
            Entry {
                ticket,
                session: None,
                deadline: Instant::now() + pending,
                offered: None,
                claimed: false,
                response: None,
                cancel: self.stop.child_token(),
                direct: Some(Delegated {
                    claim: ClaimState::Pending,
                    limit,
                    grant: Grant {
                        plan,
                        slot: Some(held.slot),
                        _scope: held.scope,
                    },
                }),
            },
        );
        drop(entries);
        self.spawn_reaper(id);
        Ok(delegation)
    }

    fn spawn_reaper(self: &Arc<Self>, id: TicketId) {
        let broker = Arc::downgrade(self);
        let stop = self.stop.clone();
        self.tasks.spawn(async move {
            loop {
                tokio::select! {
                    () = stop.cancelled() => break,
                    () = time::sleep(REAP_INTERVAL) => {}
                }
                let Some(broker) = broker.upgrade() else {
                    break;
                };
                if !broker.reap(id) {
                    break;
                }
            }
        });
    }

    // Expires a direct ticket at its deadline; returns whether it is still held.
    fn reap(&self, id: TicketId) -> bool {
        let mut entries = sync::lock(&self.entries);
        let Some(entry) = entries.get(&id) else {
            return false;
        };
        if entry.deadline > Instant::now() {
            return true;
        }

        if let Some(entry) = entries.remove(&id) {
            entry.cancel.cancel();
        }
        false
    }

    pub fn direct_target(&self, request: &DirectRequest) -> Result<(Destination, Access, Plan)> {
        let entries = sync::lock(&self.entries);
        let entry = entries
            .get(&request.ticket)
            .ok_or_else(|| Error::denied("unknown or expired attachment grant"))?;
        let grant = entry_state(entry, request)?;
        Ok((
            entry.ticket.target.clone(),
            entry.ticket.operation.access(),
            grant.plan.clone(),
        ))
    }

    pub fn direct_apply(&self, request: &DirectRequest, ready: bool) -> Result<Reply> {
        let mut entries = sync::lock(&self.entries);
        let entry = entries
            .get_mut(&request.ticket)
            .ok_or_else(|| Error::denied("attachment grant expired"))?;
        entry_state(entry, request)?;
        let state = entry
            .direct
            .as_mut()
            .ok_or_else(|| Error::internal("attachment grant missing"))?;
        match request.action {
            Action::Claim => {
                if state.claim != ClaimState::Pending {
                    return Err(Error::denied("attachment grant already claimed"));
                }

                if !ready {
                    return Ok(Reply { ready: false });
                }

                state.claim = ClaimState::Serving;
                entry.session = Some(request.session);
                entry.deadline = (Instant::now() + SERVING_TTL).min(state.limit);
            }
            Action::Check => {
                if state.claim != ClaimState::Serving || !ready {
                    return Err(Error::denied(
                        "attachment grant is unclaimed or no longer authorized",
                    ));
                }

                entry.deadline = (Instant::now() + SERVING_TTL).min(state.limit);
            }
            Action::Close => match state.claim {
                ClaimState::Pending => {
                    if let Some(entry) = entries.remove(&request.ticket) {
                        entry.cancel.cancel();
                    }
                }
                ClaimState::Serving => {
                    // The control reply can overtake queued TLS close_notify
                    // on the data path. Retain ownership while that tail drains,
                    // but give the caller its slot back for its next operation.
                    state.claim = ClaimState::Draining;
                    entry.deadline = entry.deadline.min(Instant::now() + DRAIN_GRACE);
                    state.grant.slot = None;
                }
                ClaimState::Draining => {}
            },
        }
        Ok(Reply { ready })
    }
}

pub async fn connect(
    delegation: &Delegation,
    ticket: &Ticket,
    socket: Attachment,
) -> Result<TlsStream<Attachment>> {
    let mut stream = capsid_cluster_protocol::connect_worker(
        &delegation.cluster,
        None,
        ticket.target.node(),
        WorkerProtocol::Attachment,
        socket,
    )
    .await?;
    let handshake = async {
        write_frame(&mut stream, &delegation.voucher).await?;
        let answer: Handshake = read_frame(&mut stream).await?;
        match answer.failure {
            Some(failure) => Err(failure.error()),
            None => Ok(()),
        }
    };
    // The worker claims the ticket and prepares its side before it answers.
    let (claim, _) = windows(&ticket.operation);
    capsid_host::with_deadline(
        claim + PREPARE_TTL,
        "worker attachment handshake",
        handshake,
    )
    .await??;
    Ok(stream)
}
