pub mod delegated;

use std::{
    fmt::Display,
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_client::Attachment;
use capsid_cluster_protocol::{
    BLOB_ALPN, CHECKPOINT_ALPN, Call, DURABLE_ALPN, EDGE_ALPN, INGRESS_ALPN, LEDGER_ALPN,
    PRIVATE_SERVICE_ALPN, REPLICA_ALPN, REQUEST_TIMEOUT, Route, SEGMENT_ALPN, relay::Plan,
};
use capsid_core::{len_u64, sync};
use capsid_error::{Error, Result};
use capsid_host::net::{SESSION_TTL, read_frame, write_frame};
use capsid_identity::{Credentials, Identity, Info, PeerDigest, ScopedGrant, grant_live};
use capsid_membership::p2p::Origin;
use capsid_model::{
    AttemptId, ClusterId, InstanceId, NodeId, TicketId, cluster::WorkerSession, time::UnixMillis,
    versions,
};
use capsid_placement::node::NodeAddress;
use capsid_protocol::{ContentDigest, copy};
use serde::{Deserialize, Serialize};
use tokio::time;
use tokio_rustls::client::TlsStream;

use crate::{
    Access, Broker, ClaimState, Delegated, Destination, Entry, Failure, MAX_TICKET_BYTES,
    Operation, Target, Ticket, at_capacity,
};

pub const ALPN: &[u8] = b"capsid-attachment-v3";

// What a worker serves to others. A controller and a relay pass these on to it
// without reading them.
pub const WORKER_PROTOCOLS: [&[u8]; 10] = [
    ALPN,
    PRIVATE_SERVICE_ALPN,
    EDGE_ALPN,
    DURABLE_ALPN,
    REPLICA_ALPN,
    SEGMENT_ALPN,
    LEDGER_ALPN,
    CHECKPOINT_ALPN,
    BLOB_ALPN,
    INGRESS_ALPN,
];

pub const GRANT_TTL: Duration = Duration::from_secs(60);

const DRAIN_GRACE: Duration = Duration::from_secs(3);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);
const CLAIM_TTL: Duration = Duration::from_secs(10);
const MANAGED_CLAIM_TTL: Duration = Duration::from_secs(45);
const REAP_INTERVAL: Duration = Duration::from_millis(500);

// A valid check may use the full control request budget after its polling delay.
const SERVING_TTL: Duration = REQUEST_TIMEOUT.saturating_add(Duration::from_secs(2));

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delegation {
    pub version: u32,
    pub cluster: Info,
    pub proxy: NodeId,
    pub destination: NodeAddress,
    pub ticket: Ticket,
    pub certificate: String,
    pub key: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct DirectGrant {
    pub cluster: ClusterId,
    pub node: NodeId,
    instance: InstanceId,
    attempt: AttemptId,
    ticket: TicketId,
    // The bare hex of the operation's `ContentDigest`; SPIFFE paths do not allow its `sha256:` prefix.
    operation: String,
    pub proxy: NodeId,
}

impl DirectGrant {
    pub fn create(cluster: ClusterId, ticket: &Ticket, proxy: NodeId) -> Result<Self> {
        let target = ticket.target.attempt()?;
        Ok(Self {
            cluster,
            node: target.node,
            instance: target.instance,
            attempt: target.attempt,
            ticket: ticket.id,
            operation: ContentDigest::of(&serde_json::to_vec(&ticket.operation)?)
                .hex()
                .to_owned(),
            proxy,
        })
    }

    // Reads the grant a client presented and checks that the authenticated data
    // peer, when there is one, is the proxy the grant delegates to.
    pub fn read_from(origin: Option<&Origin>, certificate: &[u8]) -> Result<(Self, UnixMillis)> {
        let (grant, expires_at) = Self::read(certificate)?;
        if let Some(origin) = origin {
            origin.proxy(Some(grant.proxy))?;
        }
        Ok((grant, expires_at))
    }
}

impl ScopedGrant for DirectGrant {
    const SCOPE: &'static str = "attachment";

    fn cluster(&self) -> ClusterId {
        self.cluster
    }

    fn fields(&self) -> Vec<&dyn Display> {
        vec![
            &self.node,
            &self.instance,
            &self.attempt,
            &self.ticket,
            &self.operation,
            &self.proxy,
        ]
    }

    fn from_fields(cluster: ClusterId, fields: &[&str]) -> capsid_identity::Result<Self> {
        let [node, instance, attempt, ticket, operation, proxy] = fields else {
            return Err(capsid_identity::Error::denied(
                "certificate does not authorize an attachment",
            ));
        };
        let operation = ContentDigest::from_hex(operation).map_err(|error| {
            capsid_identity::Error::denied("noncanonical attachment grant").with_source(error)
        })?;
        Ok(Self {
            cluster,
            node: capsid_identity::field(node)?,
            instance: capsid_identity::field(instance)?,
            attempt: capsid_identity::field(attempt)?,
            ticket: capsid_identity::field(ticket)?,
            operation: operation.hex().to_owned(),
            proxy: capsid_identity::field(proxy)?,
        })
    }
}

impl Delegation {
    pub fn credentials(&self) -> Credentials<'_> {
        Credentials {
            certificate: &self.certificate,
            key: &self.key,
        }
    }

    pub fn validate(&self) -> Result<()> {
        let (grant, expires_at) = DirectGrant::read_leaf(&self.certificate)?;
        if self.version != versions::CLUSTER_PROTOCOL
            || grant != DirectGrant::create(self.cluster.id, &self.ticket, self.proxy)?
            || !grant_live(expires_at, UnixMillis::now(), GRANT_TTL)
            || self.destination.validate().is_err()
        {
            return Err(Error::denied(
                "attachment delegation differs from its certificate or has expired",
            ));
        }
        Ok(())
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
    fingerprint: PeerDigest,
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
    pub certificate_sha256: PeerDigest,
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
        || grant.fingerprint != request.certificate_sha256
        || entry
            .session
            .is_some_and(|session| session != request.session)
    {
        return Err(Error::denied(
            "attachment grant differs from its worker, session, certificate, or deadline",
        ));
    }
    Ok(grant)
}

// How long a delegated ticket may wait for its claim, and how long the claimed
// attachment may run.
fn windows(operation: &Operation) -> (Duration, Duration) {
    match operation {
        Operation::ManagedCopy { .. } => (MANAGED_CLAIM_TTL, copy::DEADLINE),
        Operation::Copy { action, .. } => (CLAIM_TTL, action.deadline()),
        _ => (CLAIM_TTL, SESSION_TTL),
    }
}

impl Broker {
    pub fn delegate(
        self: &Arc<Self>,
        identity: &Identity,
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
        let current = UnixMillis::now();
        let issued = capsid_identity::issue_grant(
            identity,
            DirectGrant::create(identity.info.id, &ticket, plan.proxy)?.uri(),
            current,
            GRANT_TTL,
        )?;
        let fingerprint = issued.fingerprint()?;
        let delegation = Delegation {
            version: versions::CLUSTER_PROTOCOL,
            cluster: identity.info.clone(),
            proxy: plan.proxy,
            destination: plan.destination,
            ticket,
            certificate: issued.certificate,
            key: issued.key,
        };
        let id = delegation.ticket.id;
        let mut entries = sync::lock(&self.entries);
        if self.stop.is_cancelled()
            || at_capacity(
                &entries,
                &delegation.ticket.target,
                &delegation.ticket.operation,
            )
        {
            return Err(Error::busy("remote attachment capacity is unavailable"));
        }

        let (pending, lifetime) = windows(&delegation.ticket.operation);
        let limit = Instant::now() + lifetime;
        let retained = delegation.ticket.clone();
        entries.insert(
            id,
            Entry {
                ticket: retained,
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
                        fingerprint,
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

pub async fn connect(delegation: &Delegation, socket: Attachment) -> Result<TlsStream<Attachment>> {
    delegation.validate()?;
    let handshake = async {
        let mut stream = capsid_cluster_protocol::connect_worker(
            &delegation.cluster,
            delegation.credentials(),
            delegation.ticket.target.node(),
            ALPN,
            socket,
        )
        .await?;
        write_frame(&mut stream, &delegation.ticket).await?;
        let answer: Handshake = read_frame(&mut stream).await?;
        match answer.failure {
            Some(failure) => Err(failure.error()),
            None => Ok(stream),
        }
    };
    capsid_host::with_deadline(HANDSHAKE_TIMEOUT, "worker attachment handshake", handshake).await?
}
