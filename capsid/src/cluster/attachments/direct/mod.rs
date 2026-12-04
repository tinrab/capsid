pub(crate) mod delegated;
pub(crate) mod worker;

use std::{
    fmt::Display,
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_client::Attachment;
use capsid_host::net::{SESSION_LIFETIME, read_frame, write_frame};
use capsid_identity::{Credentials, Identity, Info, PeerDigest, ScopedGrant};
use capsid_model::{
    AttemptId, ClusterId, InstanceId, NodeId, cluster::WorkerSession, time::UnixMillis, versions,
};
use capsid_store::node::NodeAddress;
use serde::{Deserialize, Serialize};
use tokio_rustls::client::TlsStream;
use uuid::Uuid;

use crate::{attachment::{self, Access, Broker, ClaimState, Delegated, Entry, Operation, Target, Ticket}, cluster::{self, proxy::relay::Plan, transport}};
use capsid_cluster_protocol::REQUEST_TIMEOUT;
use capsid_membership::p2p::Origin;
use capsid_error::{Error, Result};

pub(crate) const ALPN: &[u8] = b"capsid-attachment-v3";
const GRANT_TTL: Duration = Duration::from_secs(60);

// How far a grant certificate's validity may lead or trail this host's clock.
const CLOCK_SKEW: Duration = Duration::from_secs(30);

const DRAIN: Duration = Duration::from_secs(3);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);
const CLAIM_TTL: Duration = Duration::from_secs(10);
const MANAGED_CLAIM_TTL: Duration = Duration::from_secs(45);
const REAP_INTERVAL: Duration = Duration::from_millis(500);

// A valid check may use the full control request budget after its polling delay.
const LEASE: Duration = REQUEST_TIMEOUT.saturating_add(Duration::from_secs(2));

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Delegation {
    pub(crate) version: u32,
    pub(crate) cluster: Info,
    pub(crate) proxy: NodeId,
    pub(crate) destination: NodeAddress,
    pub(crate) ticket: Ticket,
    pub(crate) certificate: String,
    pub(crate) key: String,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct DirectGrant {
    cluster: ClusterId,
    node: NodeId,
    instance: InstanceId,
    attempt: AttemptId,
    ticket: Uuid,
    operation: String,
    pub(crate) proxy: NodeId,
}

impl DirectGrant {
    fn create(cluster: ClusterId, ticket: &Ticket, proxy: NodeId) -> Result<Self> {
        Ok(Self {
            cluster,
            node: ticket.target.node,
            instance: ticket.target.instance,
            attempt: ticket.target.attempt,
            ticket: ticket.id,
            operation: capsid_cluster_protocol::digest(&serde_json::to_vec(&ticket.operation)?),
            proxy,
        })
    }
}

impl DirectGrant {
    // Reads the grant a client presented and checks that the authenticated data
    // peer, when there is one, is the proxy the grant delegates to.
    pub(crate) fn read_from(
        origin: Option<&Origin>,
        certificate: &[u8],
    ) -> Result<(Self, UnixMillis)> {
        let (grant, expires) = Self::read(certificate)?;
        if let Some(origin) = origin {
            origin.proxy(Some(grant.proxy))?;
        }
        Ok((grant, expires))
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
            return Err(capsid_identity::Error::Invalid(
                "certificate does not authorize an attachment",
            ));
        };
        if operation.len() != 64
            || !operation
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(capsid_identity::Error::Invalid(
                "noncanonical attachment grant",
            ));
        }
        Ok(Self {
            cluster,
            node: capsid_identity::field(node)?,
            instance: capsid_identity::field(instance)?,
            attempt: capsid_identity::field(attempt)?,
            ticket: capsid_identity::field(ticket)?,
            operation: (*operation).to_owned(),
            proxy: capsid_identity::field(proxy)?,
        })
    }
}

impl Delegation {
    pub(crate) fn credentials(&self) -> Credentials<'_> {
        Credentials {
            certificate: &self.certificate,
            key: &self.key,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        let certificates = capsid_identity::certificates(&self.certificate)?;
        let leaf = certificates
            .first()
            .ok_or_else(|| Error::internal("attachment certificate is empty"))?;
        let (grant, expires) = DirectGrant::read(leaf.as_ref())?;
        let now = UnixMillis::now();
        if self.version != versions::CLUSTER_PROTOCOL
            || grant != DirectGrant::create(self.cluster.id, &self.ticket, self.proxy)?
            || expires <= now
            || expires > now + GRANT_TTL + CLOCK_SKEW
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
pub(crate) struct Held {
    pub(crate) slot: Box<dyn Send>,

    pub(crate) scope: Box<dyn Send>,
}

impl Held {
    pub(crate) fn slot(slot: impl Send + 'static) -> Self {
        Self {
            slot: Box::new(slot),
            scope: Box::new(()),
        }
    }
}

// What the broker keeps for a delegated ticket in `Delegated::grant`.
struct Grant {
    plan: Plan,
    fingerprint: PeerDigest,
    slot: Option<Box<dyn Send>>,
    _scope: Box<dyn Send>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Action {
    Claim,
    Check,
    Close,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DirectRequest {
    pub(crate) session: WorkerSession,
    pub(crate) ticket: Uuid,
    pub(crate) certificate_sha256: PeerDigest,
    pub(crate) action: Action,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reply {
    pub(crate) ready: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Handshake {
    pub(crate) failure: Option<super::Failure>,
}

fn grant(state: &Delegated) -> Result<&Grant> {
    state
        .grant
        .downcast_ref()
        .ok_or_else(|| Error::internal("delegated attachment holds another grant"))
}

fn entry_state<'a>(entry: &'a Entry, request: &DirectRequest) -> Result<&'a Grant> {
    let state = entry
        .direct
        .as_ref()
        .ok_or_else(|| Error::denied("ticket does not authorize direct attachment"))?;
    let grant = grant(state)?;
    if entry.deadline <= Instant::now()
        || entry.ticket.target.node != request.session.node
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
        Operation::ManagedCopy { .. } => (MANAGED_CLAIM_TTL, capsid_protocol::copy::DEADLINE),
        Operation::Copy { .. } => (CLAIM_TTL, capsid_protocol::copy::DEADLINE),
        _ => (CLAIM_TTL, SESSION_LIFETIME),
    }
}

impl Broker {
    pub(crate) fn delegate(
        self: &Arc<Self>,
        identity: &Identity,
        plan: Plan,
        target: Target,
        operation: Operation,
        held: Held,
    ) -> Result<Delegation> {
        let operation_bytes = serde_json::to_vec(&operation)?;
        if operation_bytes.len() > attachment::MAX_TICKET_BYTES || target.node != plan.worker {
            return Err(Error::invalid(
                "invalid attachment operation size or worker",
            ));
        }

        let ticket = Ticket {
            id: Uuid::new_v4(),
            target,
            operation,
        };
        let current = UnixMillis::now();
        let issued = capsid_identity::issue_grant(
            identity,
            DirectGrant::create(identity.info.id, &ticket, plan.proxy)?.uri(),
            current - CLOCK_SKEW,
            current + GRANT_TTL,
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
        let mut entries = capsid_host::lock(&self.entries);
        if self.stop.is_cancelled()
            || attachment::at_capacity(&entries, plan.worker, delegation.ticket.operation.is_data())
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
                claimed: false,
                response: None,
                cancel: self.stop.child_token(),
                direct: Some(Delegated {
                    claim: ClaimState::Pending,
                    limit,
                    grant: Box::new(Grant {
                        plan,
                        fingerprint,
                        slot: Some(held.slot),
                        _scope: held.scope,
                    }),
                }),
            },
        );
        drop(entries);
        self.spawn_reaper(id);
        Ok(delegation)
    }

    fn spawn_reaper(self: &Arc<Self>, id: Uuid) {
        let broker = Arc::downgrade(self);
        let stop = self.stop.clone();
        self.tasks.spawn(async move {
            loop {
                tokio::select! {
                    () = stop.cancelled() => break,
                    () = tokio::time::sleep(REAP_INTERVAL) => {}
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
    fn reap(&self, id: Uuid) -> bool {
        let mut entries = capsid_host::lock(&self.entries);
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

    pub(crate) fn direct_target(&self, request: &DirectRequest) -> Result<(Target, Access, Plan)> {
        let entries = capsid_host::lock(&self.entries);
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

    pub(crate) fn direct_apply(&self, request: &DirectRequest, ready: bool) -> Result<Reply> {
        let mut entries = capsid_host::lock(&self.entries);
        let entry = entries
            .get_mut(&request.ticket)
            .ok_or_else(|| Error::denied("attachment grant expired"))?;
        entry_state(entry, request)?;
        let state = entry
            .direct
            .as_mut()
            .ok_or_else(|| Error::internal("attachment grant missing"))?;
        if entry.deadline <= Instant::now() {
            return Err(Error::denied("attachment grant expired"));
        }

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
                entry.deadline = (Instant::now() + LEASE).min(state.limit);
            }
            Action::Check => {
                if state.claim != ClaimState::Serving || !ready {
                    return Err(Error::denied(
                        "attachment grant is unclaimed or no longer authorized",
                    ));
                }

                entry.deadline = (Instant::now() + LEASE).min(state.limit);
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
                    entry.deadline = entry.deadline.min(Instant::now() + DRAIN);
                    if let Some(grant) = state.grant.downcast_mut::<Grant>() {
                        grant.slot = None;
                    }
                }
                ClaimState::Draining => {}
            },
        }
        Ok(Reply { ready })
    }
}

pub(crate) async fn connect(
    delegation: &Delegation,
    socket: Attachment,
) -> Result<TlsStream<Attachment>> {
    delegation.validate()?;
    let mut stream = capsid_host::with_deadline(
        HANDSHAKE_TIMEOUT,
        "worker attachment TLS handshake",
        capsid_cluster_protocol::connect_worker(
            &delegation.cluster,
            delegation.credentials(),
            delegation.ticket.target.node,
            ALPN,
            socket,
        ),
    )
    .await??;
    write_frame(&mut stream, &delegation.ticket).await?;
    let handshake: Handshake = read_frame(&mut stream).await?;
    if let Some(failure) = handshake.failure {
        return Err(failure.error());
    }
    Ok(stream)
}

#[cfg(test)]
mod tests;
