//! One-use attachment authorization; encrypted payloads bypass the controller.

use super::{Access, Broker, Entry, Operation, Target, Ticket};
use crate::versions;
use crate::{
    cluster::{self, Info, pki, proxy::relay::Plan, sessions::Session},
    domain::{ClusterId, NodeId},
};
use rcgen::{CertificateParams, ExtendedKeyUsagePurpose, KeyPair, KeyUsagePurpose, SanType};
use serde::{Deserialize, Serialize};
use std::{
    io,
    sync::Arc,
    time::{Duration, Instant},
};
use uuid::Uuid;

#[cfg(test)]
mod tests;
pub(crate) mod worker;

pub(crate) const ALPN: &[u8] = b"cell-attachment-v3";
pub(crate) const HEADER: &str = "x-cell-attachment-route";
const CERT_TTL: i64 = 60;
const DRAIN: Duration = Duration::from_secs(3);
// A valid check may use the full control request budget after its polling delay.
const LEASE: Duration =
    super::super::transport::REQUEST_TIMEOUT.saturating_add(Duration::from_secs(2));

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Delegation {
    pub version: u32,
    pub cluster: Info,
    pub proxy: NodeId,
    pub destination: crate::node::Destination,
    pub ticket: Ticket,
    pub certificate: String,
    pub key: String,
}
#[derive(Debug, PartialEq, Eq)]
pub(in crate::cluster) struct Grant {
    cluster: ClusterId,
    node: NodeId,
    instance: crate::domain::InstanceId,
    attempt: crate::domain::AttemptId,
    ticket: Uuid,
    operation: String,
    pub(in crate::cluster) proxy: NodeId,
}
impl Grant {
    fn new(cluster: ClusterId, ticket: &Ticket, proxy: NodeId) -> io::Result<Self> {
        Ok(Self {
            cluster,
            node: ticket.target.node,
            instance: ticket.target.instance,
            attempt: ticket.target.attempt,
            ticket: ticket.id,
            operation: cluster::digest(
                &serde_json::to_vec(&ticket.operation).map_err(io::Error::other)?,
            ),
            proxy,
        })
    }
    fn uri(&self) -> String {
        format!(
            "spiffe://cell/{}/attachment/{}/{}/{}/{}/{}/{}",
            self.cluster,
            self.node,
            self.instance,
            self.attempt,
            self.ticket,
            self.operation,
            self.proxy
        )
    }
    pub(in crate::cluster) fn parse(der: &[u8]) -> io::Result<(Self, i64)> {
        let (_, certificate) =
            x509_parser::parse_x509_certificate(der).map_err(io::Error::other)?;
        let names = certificate
            .subject_alternative_name()
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("attachment certificate has no grant"))?;
        let [x509_parser::extensions::GeneralName::URI(uri)] = names.value.general_names.as_slice()
        else {
            return Err(io::Error::other(
                "attachment certificate needs exactly one scoped URI",
            ));
        };
        let url = url::Url::parse(uri).map_err(io::Error::other)?;
        let parts: Vec<_> = url
            .path_segments()
            .ok_or_else(|| io::Error::other("invalid attachment grant URI"))?
            .collect();
        let [
            cluster,
            "attachment",
            node,
            instance,
            attempt,
            ticket,
            operation,
            proxy,
        ] = parts.as_slice()
        else {
            return Err(io::Error::other(
                "certificate does not authorize an attachment",
            ));
        };
        let grant = Self {
            cluster: cluster.parse().map_err(io::Error::other)?,
            node: node.parse().map_err(io::Error::other)?,
            instance: instance.parse().map_err(io::Error::other)?,
            attempt: attempt.parse().map_err(io::Error::other)?,
            ticket: ticket.parse().map_err(io::Error::other)?,
            operation: (*operation).to_owned(),
            proxy: proxy.parse().map_err(io::Error::other)?,
        };
        if grant.uri() != *uri
            || grant.operation.len() != 64
            || !grant
                .operation
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(io::Error::other("noncanonical attachment grant"));
        }
        Ok((grant, certificate.validity().not_after.timestamp()))
    }
}
impl Delegation {
    pub(crate) fn validate(&self) -> io::Result<()> {
        let certificates = pki::certificates(&self.certificate)?;
        let leaf = certificates
            .first()
            .ok_or_else(|| io::Error::other("attachment certificate is empty"))?;
        let (grant, expires) = Grant::parse(leaf.as_ref())?;
        if self.version != versions::CLUSTER
            || grant != Grant::new(self.cluster.id, &self.ticket, self.proxy)?
            || expires <= cluster::now()?
            || expires > cluster::now()? + CERT_TTL + 30
            || self.destination.validate().is_err()
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "attachment delegation differs from its certificate or has expired",
            ));
        }
        Ok(())
    }
}

pub(super) struct EntryState {
    plan: Plan,
    fingerprint: String,
    pub(super) claim: ClaimState,
    limit: Instant,
    _scope: Box<dyn Send>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ClaimState {
    Pending,
    Serving,
    Draining,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::cluster) enum Action {
    Claim,
    Check,
    Close,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::cluster) struct Request {
    pub session: Session,
    pub ticket: Uuid,
    pub certificate_sha256: String,
    pub action: Action,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::cluster) struct Reply {
    pub ready: bool,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::cluster) struct Handshake {
    pub failure: Option<super::Failure>,
}

fn validate_entry<'a>(entry: &'a Entry, request: &Request) -> io::Result<&'a EntryState> {
    let state = entry.direct.as_ref().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "ticket does not authorize direct attachment",
        )
    })?;
    if entry.deadline <= Instant::now()
        || entry.ticket.target.node != request.session.node
        || state.fingerprint != request.certificate_sha256
        || entry
            .session
            .is_some_and(|session| session != request.session)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "attachment grant differs from its worker, session, certificate, or deadline",
        ));
    }
    Ok(state)
}

impl Broker {
    pub(in crate::cluster) fn delegate(
        self: &Arc<Self>,
        identity: &cluster::Identity,
        plan: Plan,
        target: Target,
        operation: Operation,
        scope: Box<dyn Send>,
    ) -> io::Result<Delegation> {
        let operation_bytes = serde_json::to_vec(&operation).map_err(io::Error::other)?;
        if operation_bytes.len() > cluster::BODY_LIMIT || target.node != plan.worker {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid attachment operation size or worker",
            ));
        }
        let ticket = Ticket {
            id: Uuid::new_v4(),
            target,
            operation,
        };
        let key = KeyPair::generate().map_err(io::Error::other)?;
        let mut params = CertificateParams::default();
        params.subject_alt_names = vec![SanType::URI(
            Grant::new(identity.info.id, &ticket, plan.proxy)?
                .uri()
                .try_into()
                .map_err(io::Error::other)?,
        )];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        let current =
            time::OffsetDateTime::from_unix_timestamp(cluster::now()?).map_err(io::Error::other)?;
        params.not_before = current - time::Duration::seconds(30);
        params.not_after = current + time::Duration::seconds(CERT_TTL);
        let cert = params
            .signed_by(&key, &pki::issuer(identity)?)
            .map_err(io::Error::other)?;
        let delegation = Delegation {
            version: versions::CLUSTER,
            cluster: identity.info.clone(),
            proxy: plan.proxy,
            destination: plan.destination,
            ticket,
            certificate: cert.pem(),
            key: key.serialize_pem(),
        };
        let id = delegation.ticket.id;
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| io::Error::other("attachment broker lock unavailable"))?;
        if self.stop.is_cancelled()
            || super::at_capacity(&entries, plan.worker, delegation.ticket.operation.is_data())
        {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "remote attachment capacity is unavailable",
            ));
        }
        let managed = matches!(delegation.ticket.operation, Operation::ManagedCopy { .. });
        let pending = Duration::from_secs(if managed { 45 } else { 10 });
        let limit = Instant::now()
            + Duration::from_secs(
                if matches!(
                    delegation.ticket.operation,
                    Operation::Copy { .. } | Operation::ManagedCopy { .. }
                ) {
                    cell_protocol::copy::DEADLINE_SECS
                } else {
                    24 * 3600
                },
            );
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
                direct: Some(EntryState {
                    plan,
                    fingerprint: cluster::digest(cert.der()),
                    claim: ClaimState::Pending,
                    limit,
                    _scope: scope,
                }),
            },
        );
        drop(entries);
        let broker = Arc::downgrade(self);
        let stop = self.stop.clone();
        self.tasks.spawn(async move {
            loop {
                tokio::select! {_=stop.cancelled()=>break,_=tokio::time::sleep(Duration::from_millis(500))=>{}}
                let Some(broker)=broker.upgrade() else {break;};
                let Ok(mut entries)=broker.entries.lock() else {break;};
                let Some(entry)=entries.get(&id) else {break;};
                if entry.deadline<=Instant::now() {if let Some(entry)=entries.remove(&id){entry.cancel.cancel();}break;}
            }
        });
        Ok(delegation)
    }

    pub(in crate::cluster) fn direct_target(
        &self,
        request: &Request,
    ) -> io::Result<(Target, Access, Plan)> {
        let entries = self
            .entries
            .lock()
            .map_err(|_| io::Error::other("attachment broker lock unavailable"))?;
        let entry = entries.get(&request.ticket).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "unknown or expired attachment grant",
            )
        })?;
        let state = validate_entry(entry, request)?;
        Ok((
            entry.ticket.target.clone(),
            entry.ticket.operation.access(),
            state.plan.clone(),
        ))
    }

    pub(in crate::cluster) fn direct_apply(
        &self,
        request: &Request,
        ready: bool,
    ) -> io::Result<Reply> {
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| io::Error::other("attachment broker lock unavailable"))?;
        let entry = entries.get_mut(&request.ticket).ok_or_else(|| {
            io::Error::new(io::ErrorKind::PermissionDenied, "attachment grant expired")
        })?;
        validate_entry(entry, request)?;
        let state = entry
            .direct
            .as_mut()
            .ok_or_else(|| io::Error::other("attachment grant missing"))?;
        if entry.deadline <= Instant::now() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "attachment grant expired",
            ));
        }
        match request.action {
            Action::Claim => {
                if state.claim != ClaimState::Pending {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "attachment grant already claimed",
                    ));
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
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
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
                    // on the data path. Retain ownership while that tail drains.
                    state.claim = ClaimState::Draining;
                    entry.deadline = entry.deadline.min(Instant::now() + DRAIN);
                }
                ClaimState::Draining => {}
            },
        }
        Ok(Reply { ready })
    }
}

pub(crate) async fn read<T: serde::de::DeserializeOwned>(
    stream: &mut (impl tokio::io::AsyncRead + Unpin),
) -> io::Result<T> {
    use tokio::io::AsyncReadExt;
    let length = stream.read_u32().await? as usize;
    if length == 0 || length > cell_protocol::MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid attachment frame length",
        ));
    }
    let mut bytes = vec![0; length];
    stream.read_exact(&mut bytes).await?;
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}
pub(crate) async fn write<T: Serialize>(
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    value: &T,
) -> io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut bytes = Vec::new();
    cell_protocol::write_frame(&mut bytes, value)?;
    stream.write_all(&bytes).await?;
    // Peer tunnels may buffer their final packet. Make the complete frame
    // visible before a caller starts waiting for the corresponding response.
    stream.flush().await
}

pub(crate) async fn connect(
    delegation: &Delegation,
    socket: crate::client::Attachment,
) -> io::Result<tokio_rustls::client::TlsStream<crate::client::Attachment>> {
    delegation.validate()?;
    let mut config = pki::client(
        &delegation.cluster,
        Some((&delegation.certificate, &delegation.key)),
    )?;
    config.alpn_protocols = vec![ALPN.to_vec()];
    let name =
        rustls::pki_types::ServerName::try_from(pki::worker_name(delegation.ticket.target.node))
            .map_err(io::Error::other)?;
    let mut stream = tokio::time::timeout(
        Duration::from_secs(3),
        tokio_rustls::TlsConnector::from(Arc::new(config)).connect(name, socket),
    )
    .await
    .map_err(io::Error::other)??;
    if stream.get_ref().1.alpn_protocol() != Some(ALPN) {
        return Err(io::Error::other(
            "worker selected an unsupported attachment protocol",
        ));
    }
    write(&mut stream, &delegation.ticket).await?;
    let handshake: Handshake = read(&mut stream).await?;
    if let Some(failure) = handshake.failure {
        return Err(failure.error());
    }
    Ok(stream)
}
