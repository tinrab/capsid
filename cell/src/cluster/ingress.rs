//! Direct publisher-to-worker traffic, authorized by short-lived port certificates.

use super::{Endpoint, Identity, Info, now, pki, private_read, worker::load_membership};
use crate::{
    domain::{
        AttemptId, ClusterId, DesiredState, InstanceId, NodeId, ObservedState, RevisionId,
        WorkloadId,
    },
    host,
    store::WorkerJournal,
    supervisor::{self, SupervisorConfig},
};
use cell_protocol::{forwarding, read_frame, write_frame};
use rcgen::{CertificateParams, ExtendedKeyUsagePurpose, KeyPair, KeyUsagePurpose, SanType};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io,
    num::NonZeroU16,
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    task::{JoinHandle, JoinSet},
};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_util::sync::CancellationToken;

pub(crate) const VERSION: u32 = 2;
pub(super) const ALPN: &[u8] = b"cell-service-ingress-v1";
const TTL: i64 = 300;
const LIMIT: usize = 16;
const SESSION_LIFETIME: Duration = Duration::from_secs(24 * 60 * 60);
const IDLE: Duration = Duration::from_secs(300);

/// Admit only a current data protocol and a connected outbound relay capability.
pub(crate) fn capable(report: &crate::node::Inspection) -> bool {
    report.ingress.is_some_and(|ingress| {
        ingress.available()
            && ingress.version() == VERSION
            && ingress.validate().is_ok()
            && (ingress.relay().is_none()
                || report.attachment_version == Some(super::attachments::DIRECT_CAPABILITY))
    })
}

struct Traffic<T> {
    inner: T,
    last: Arc<Mutex<std::time::Instant>>,
}

async fn idle(last: Arc<Mutex<std::time::Instant>>) {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        if last.lock().map_or(true, |last| last.elapsed() >= IDLE) {
            return;
        }
    }
}
impl<T> Traffic<T> {
    fn touch(&self) -> io::Result<()> {
        *self
            .last
            .lock()
            .map_err(|_| io::Error::other("ingress activity accounting failed"))? =
            std::time::Instant::now();
        Ok(())
    }
}
impl<T: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Traffic<T> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buffer.filled().len();
        let result = std::pin::Pin::new(&mut this.inner).poll_read(cx, buffer);
        if matches!(result, std::task::Poll::Ready(Ok(())))
            && buffer.filled().len() > before
            && let Err(error) = this.touch()
        {
            return std::task::Poll::Ready(Err(error));
        }
        result
    }
}
impl<T: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Traffic<T> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        let this = self.get_mut();
        let result = std::pin::Pin::new(&mut this.inner).poll_write(cx, bytes);
        if matches!(result,std::task::Poll::Ready(Ok(count)) if count>0)
            && let Err(error) = this.touch()
        {
            return std::task::Poll::Ready(Err(error));
        }
        result
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

#[derive(Clone, PartialEq, Eq)]
struct Grant {
    cluster: ClusterId,
    node: NodeId,
    workload: WorkloadId,
    revision: RevisionId,
    instance: InstanceId,
    attempt: AttemptId,
    port: NonZeroU16,
}
impl Grant {
    fn uri(&self) -> String {
        format!(
            "spiffe://cell/{}/ingress/{}/{}/{}/{}/{}/{}",
            self.cluster,
            self.node,
            self.workload,
            self.revision,
            self.instance,
            self.attempt,
            self.port
        )
    }
    fn from_certificate(der: &[u8]) -> io::Result<(Self, i64)> {
        let (_, certificate) =
            x509_parser::parse_x509_certificate(der).map_err(io::Error::other)?;
        let names = certificate
            .subject_alternative_name()
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("ingress certificate has no grant"))?;
        let [x509_parser::extensions::GeneralName::URI(uri)] = names.value.general_names.as_slice()
        else {
            return Err(io::Error::other(
                "ingress certificate requires exactly one scoped URI",
            ));
        };
        let url = url::Url::parse(uri).map_err(io::Error::other)?;
        let fields: Vec<_> = url
            .path_segments()
            .ok_or_else(|| io::Error::other("invalid ingress URI"))?
            .collect();
        let [
            cluster,
            "ingress",
            node,
            workload,
            revision,
            instance,
            attempt,
            port,
        ] = fields.as_slice()
        else {
            return Err(io::Error::other(
                "certificate does not authorize service ingress",
            ));
        };
        let grant = Self {
            cluster: cluster.parse().map_err(io::Error::other)?,
            node: node.parse().map_err(io::Error::other)?,
            workload: workload.parse().map_err(io::Error::other)?,
            revision: revision.parse().map_err(io::Error::other)?,
            instance: instance.parse().map_err(io::Error::other)?,
            attempt: attempt.parse().map_err(io::Error::other)?,
            port: port.parse().map_err(io::Error::other)?,
        };
        if grant.uri() != *uri {
            return Err(io::Error::other("noncanonical ingress grant"));
        }
        Ok((grant, certificate.validity().not_after.timestamp()))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Credential {
    certificate: String,
    key: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Configuration {
    pub(super) cluster: Info,
    pub(super) node: NodeId,
    ingress: crate::node::Ingress,
    pub(super) workload: WorkloadId,
    pub(super) target: crate::workload::PublicationTarget,
    pub(super) expires: i64,
    ports: BTreeMap<NonZeroU16, Credential>,
}

impl Configuration {
    pub(super) fn install(&self, root: &Path) -> io::Result<()> {
        self.validate()?;
        let file = path(root, self.workload, self.target.attempt);
        supervisor::private_directory(
            file.parent()
                .ok_or_else(|| io::Error::other("ingress route has no parent"))?,
        )?;
        let bytes = serde_json::to_vec(self).map_err(io::Error::other)?;
        if std::fs::read(&file).ok().as_deref() != Some(bytes.as_slice()) {
            host::atomic_json(&file, self)?;
        }
        Ok(())
    }
    fn validate(&self) -> io::Result<()> {
        self.ingress.validate()?;
        if self.ingress.version() != VERSION || !self.ingress.available() {
            return Err(io::Error::other("unsupported or unavailable ingress route"));
        }
        if self.ports.is_empty() {
            return Err(io::Error::other("ingress route has no declared ports"));
        }
        for (port, credential) in &self.ports {
            let der = pki::certificates(&credential.certificate)?;
            let leaf = der
                .first()
                .ok_or_else(|| io::Error::other("ingress route has no certificate"))?;
            let (grant, expires) = Grant::from_certificate(leaf.as_ref())?;
            if grant
                != (Grant {
                    cluster: self.cluster.id,
                    node: self.node,
                    workload: self.workload,
                    revision: self.target.revision,
                    instance: self.target.instance,
                    attempt: self.target.attempt,
                    port: *port,
                })
                || expires != self.expires
            {
                return Err(io::Error::other(
                    "ingress certificate does not match its route identity or port",
                ));
            }
        }
        Ok(())
    }
}

pub(super) fn export(
    root: &Path,
    workload: WorkloadId,
    target: &crate::workload::PublicationTarget,
    ports: &[crate::ports::PublishedPort],
) -> io::Result<Configuration> {
    let mut config: Configuration = private_read(&path(root, workload, target.attempt))?;
    config.validate()?;
    if config.workload != workload || config.target != *target || config.expires <= now()? {
        return Err(io::Error::other(
            "proxy ingress route is stale or belongs to another target",
        ));
    }
    config
        .ports
        .retain(|port, _| ports.iter().any(|p| p.guest_port == *port));
    if ports
        .iter()
        .any(|port| !config.ports.contains_key(&port.guest_port))
    {
        return Err(io::Error::other(
            "proxy binding is outside the declared ingress ports",
        ));
    }
    Ok(config)
}

fn path(root: &Path, workload: WorkloadId, attempt: AttemptId) -> PathBuf {
    root.join("publishers")
        .join(workload.to_string())
        .join("ingress")
        .join(format!("{attempt}.json"))
}

pub(crate) fn retain(
    root: &Path,
    workload: WorkloadId,
    targets: &[crate::workload::PublicationTarget],
) -> io::Result<()> {
    let directory = root
        .join("publishers")
        .join(workload.to_string())
        .join("ingress");
    let entries = match std::fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        let file = entry.path();
        let abandoned = file
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix('.'))
            .and_then(|name| name.strip_suffix(".tmp"))
            .is_some_and(|name| uuid::Uuid::parse_str(name).is_ok());
        if abandoned && entry.file_type()?.is_file() {
            // This directory has one writer. A completed prepare has no live atomic-json temp.
            std::fs::remove_file(file)?;
            continue;
        }
        let attempt: AttemptId = file
            .file_stem()
            .and_then(|name| name.to_str())
            .ok_or_else(|| io::Error::other("unrecognized ingress credential filename"))?
            .parse()
            .map_err(io::Error::other)?;
        if file.extension().is_none_or(|extension| extension != "json")
            || !entry.file_type()?.is_file()
        {
            return Err(io::Error::other("unrecognized ingress credential entry"));
        }
        if !targets.iter().any(|target| target.attempt == attempt) {
            std::fs::remove_file(file)?;
        }
    }
    std::fs::File::open(directory)?.sync_all()
}

pub(crate) fn prepare(
    root: &Path,
    workload: WorkloadId,
    target: &crate::workload::PublicationTarget,
    node: NodeId,
    ingress: crate::node::Ingress,
    ports: &[crate::ports::PublishedPort],
) -> io::Result<()> {
    let identity: Identity = private_read(&root.join("cluster/identity.json"))?;
    let current = now()?;
    let path = path(root, workload, target.attempt);
    let wanted: std::collections::BTreeSet<_> = ports.iter().map(|p| p.guest_port).collect();
    match private_read::<Configuration>(&path) {
        Ok(old)
            if old.cluster.id == identity.info.id
                && old.node == node
                && old.ingress == ingress
                && old.workload == workload
                && old.target == *target
                && old.expires > current + 60
                && old
                    .ports
                    .keys()
                    .copied()
                    .collect::<std::collections::BTreeSet<_>>()
                    == wanted =>
        {
            return Ok(());
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let mut credentials = BTreeMap::new();
    for port in wanted {
        let grant = Grant {
            cluster: identity.info.id,
            node,
            workload,
            revision: target.revision,
            instance: target.instance,
            attempt: target.attempt,
            port,
        };
        let key = KeyPair::generate().map_err(io::Error::other)?;
        let mut params = CertificateParams::default();
        params.subject_alt_names = vec![SanType::URI(
            grant.uri().try_into().map_err(io::Error::other)?,
        )];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.not_before =
            time::OffsetDateTime::from_unix_timestamp(current - 30).map_err(io::Error::other)?;
        params.not_after =
            time::OffsetDateTime::from_unix_timestamp(current + TTL).map_err(io::Error::other)?;
        let certificate = params
            .signed_by(&key, &pki::issuer(&identity)?)
            .map_err(io::Error::other)?;
        credentials.insert(
            port,
            Credential {
                certificate: certificate.pem(),
                key: key.serialize_pem(),
            },
        );
    }
    supervisor::private_directory(
        path.parent()
            .ok_or_else(|| io::Error::other("ingress credential has no parent"))?,
    )?;
    host::atomic_json(
        &path,
        &Configuration {
            cluster: identity.info,
            node,
            ingress,
            workload,
            target: target.clone(),
            expires: current + TTL,
            ports: credentials,
        },
    )
}

pub(crate) fn server_capable(root: &Path) -> io::Result<bool> {
    let membership = load_membership(root)?;
    let der = pki::certificates(&membership.certificate.certificate)?;
    let leaf = der
        .first()
        .ok_or_else(|| io::Error::other("worker certificate is empty"))?;
    let (_, certificate) =
        x509_parser::parse_x509_certificate(leaf.as_ref()).map_err(io::Error::other)?;
    Ok(certificate.extended_key_usage().map_err(io::Error::other)?.is_some_and(|usage|usage.value.server_auth)
        && certificate.subject_alternative_name().map_err(io::Error::other)?.is_some_and(|names|
            names.value.general_names.iter().any(|name|matches!(name,x509_parser::extensions::GeneralName::DNSName(name) if *name == pki::worker_name(membership.certificate.member.node)))))
}

pub(crate) struct Task {
    task: JoinHandle<io::Result<()>>,
    stop: CancellationToken,
}
impl Drop for Task {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}
impl Task {
    pub async fn start(
        root: PathBuf,
        endpoint: Endpoint,
        direct: Option<super::attachments::direct::worker::Context>,
        private: Option<tokio::sync::watch::Receiver<Option<super::sessions::Session>>>,
    ) -> io::Result<Self> {
        if !server_capable(&root)? {
            return Err(io::Error::other(
                "worker certificate lacks ingress identity; upgrade the controller and renew credentials",
            ));
        }
        let listener = TcpListener::bind(std::net::SocketAddr::from(endpoint)).await?;
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            let permits = Arc::new(tokio::sync::Semaphore::new(LIMIT));
            let errors = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            loop {
                tokio::select! {
                    _=cancelled.cancelled()=>break,
                    Some(_)=connections.join_next(),if !connections.is_empty()=>{},
                    accepted=listener.accept()=>{
                        let (socket,_)=accepted?;
                        let Ok(permit)=Arc::clone(&permits).try_acquire_owned() else {continue;};
                        let root=root.clone();
                        let stop=cancelled.clone();
                        let errors=Arc::clone(&errors);
                        let direct=direct.clone();
                        let private=private.clone();
                        connections.spawn(async move {
                            let _permit=permit;
                            tokio::select! {
                                _=stop.cancelled()=>{},
                                result=serve(root,socket,direct,private,None)=>{
                                    if let Err(error)=result {
                                        let count=errors.fetch_add(1,Ordering::Relaxed);
                                        if count<16 { eprintln!("worker ingress: {}",error.to_string().chars().take(512).collect::<String>()); }
                                        if count==16 { eprintln!("worker ingress: further connection errors suppressed"); }
                                    }
                                }
                            }
                        });
                    }
                }
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
            Ok(())
        });
        Ok(Self { task, stop })
    }
    pub fn check(&self) -> io::Result<()> {
        if self.task.is_finished() {
            Err(io::Error::other("worker ingress listener stopped"))
        } else {
            Ok(())
        }
    }
    pub async fn shutdown(mut self) {
        self.stop.cancel();
        let _ = (&mut self.task).await;
    }
}

pub(super) async fn serve<T>(
    root: PathBuf,
    socket: T,
    direct: Option<super::attachments::direct::worker::Context>,
    private: Option<tokio::sync::watch::Receiver<Option<super::sessions::Session>>>,
    origin: Option<super::p2p::Origin>,
) -> io::Result<()>
where
    T: crate::client::Stream + std::os::fd::AsFd + 'static,
{
    let membership = load_membership(&root)?;
    let mut config = pki::node_server(
        &membership.cluster,
        &membership.certificate.certificate,
        &membership.key,
        vec![ALPN.to_vec()],
    )?;
    if private.is_some() {
        config
            .alpn_protocols
            .push(super::private_services::ALPN.to_vec());
    }
    if direct.is_some() {
        config
            .alpn_protocols
            .push(super::attachments::direct::ALPN.to_vec());
    }
    let stream = tokio::time::timeout(
        forwarding::CONNECT_TIMEOUT,
        TlsAcceptor::from(Arc::new(config)).accept(socket),
    )
    .await
    .map_err(io::Error::other)??;
    if stream.get_ref().1.alpn_protocol() == Some(super::private_services::ALPN) {
        if let Some(origin) = &origin {
            let certificate = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|c| c.first())
                .ok_or_else(|| io::Error::other("private source certificate missing"))?;
            origin.worker(&super::digest(certificate.as_ref()))?;
        }
        return super::private_services::incoming(
            root,
            stream,
            private.ok_or_else(|| io::Error::other("private services unavailable"))?,
        )
        .await;
    }
    if stream.get_ref().1.alpn_protocol() == Some(super::attachments::direct::ALPN) {
        return super::attachments::direct::worker::serve(
            root,
            stream,
            direct.ok_or_else(|| io::Error::other("direct attachments unavailable"))?,
            origin,
        )
        .await;
    }
    if stream.get_ref().1.alpn_protocol() != Some(ALPN) {
        return Err(io::Error::other("ingress ALPN required"));
    }
    if let Some(origin) = &origin {
        origin.proxy(None)?;
    }
    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .ok_or_else(|| io::Error::other("ingress client certificate required"))?;
    let (grant, expires) = Grant::from_certificate(certificate.as_ref())?;
    if grant.cluster != membership.cluster.id || grant.node != membership.certificate.member.node {
        return Err(io::Error::other(
            "ingress grant belongs to another worker or cluster",
        ));
    }
    let remaining = u64::try_from(expires - now()?).map_err(io::Error::other)?;
    if remaining == 0 || remaining > TTL as u64 + 30 {
        return Err(io::Error::other("ingress grant lifetime is invalid"));
    }
    let guest = tokio::task::spawn_blocking(move || guest(&root, &grant))
        .await
        .map_err(io::Error::other)??;
    let mut guest = tokio::net::UnixStream::from_std(guest)?;
    let mut stream = stream;
    relay(&mut stream, &mut guest).await
}

pub(super) async fn relay<A, B>(stream: &mut A, guest: &mut B) -> io::Result<()>
where
    A: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    B: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let last = Arc::new(Mutex::new(std::time::Instant::now()));
    let mut stream = Traffic {
        inner: stream,
        last: Arc::clone(&last),
    };
    // Certificate expiry bounds new admissions. Established TCP sessions survive refresh.
    tokio::select! {
        result=tokio::time::timeout(SESSION_LIFETIME,tokio::io::copy_bidirectional_with_sizes(&mut stream,guest,8192,8192))=>{result.map_err(io::Error::other)??;},
        _=idle(last)=>return Err(io::Error::new(io::ErrorKind::TimedOut,"ingress stream idle deadline reached")),
    }
    Ok(())
}

fn guest(root: &Path, grant: &Grant) -> io::Result<UnixStream> {
    let journal = WorkerJournal::open(&root.join("worker.db")).map_err(io::Error::other)?;
    let instance = journal.execution_instance(grant.instance)?;
    if journal.node_id().map_err(io::Error::other)? != grant.node
        || instance.attempt != grant.attempt
        || instance.publisher != Some(grant.workload)
        || instance.desired != DesiredState::Running
        || !instance
            .spec
            .published_ports
            .iter()
            .any(|port| port.guest_port == grant.port)
    {
        return Err(io::Error::other(
            "ingress grant differs from accepted execution ownership",
        ));
    }
    let config: SupervisorConfig = host::read_json(
        &root
            .join("attempts")
            .join(grant.attempt.to_string())
            .join("supervisor.json"),
    )?;
    let status: supervisor::Snapshot = host::read_json(
        &root
            .join("attempts")
            .join(grant.attempt.to_string())
            .join("status.json"),
    )?;
    if config.instance != grant.instance
        || config.attempt != grant.attempt
        || config.publisher != Some(grant.workload)
        || !matches!(config.purpose, supervisor::Purpose::Application)
        || !matches!(status.observed, ObservedState::Running { .. })
        || instance.spec.process.readiness.is_some()
            && !matches!(
                status.observed,
                ObservedState::Running {
                    application_ready: true,
                    ..
                }
            )
    {
        return Err(io::Error::other(
            "ingress requires the current ready application VM",
        ));
    }
    // Reuse the guest's existing declared-port handshake. Payload starts only after acceptance.
    let mut guest = host::connect_vsock(
        &supervisor::vm_root(root, &config).join("vsock.sock"),
        forwarding::PORT,
        forwarding::CONNECT_TIMEOUT,
    )?;
    write_frame(
        &mut guest,
        &forwarding::Request {
            version: forwarding::VERSION,
            attempt: grant.attempt.to_string(),
            port: grant.port,
        },
    )?;
    let response: forwarding::Response = read_frame(&mut guest)?;
    if response.version != forwarding::VERSION
        || response.attempt != grant.attempt.to_string()
        || !response.accepted
    {
        return Err(io::Error::other("guest rejected ingress"));
    }
    let socket: UnixStream = guest.into_socket().into();
    socket.set_nonblocking(true)?;
    Ok(socket)
}

/// One publisher runtime owns the asynchronous TLS bridges used by its bounded relays.
pub(crate) struct Client(tokio::runtime::Runtime);
impl Client {
    pub fn new() -> io::Result<Arc<Self>> {
        Ok(Arc::new(Self(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?,
        )))
    }
    pub fn endpoint(
        self: &Arc<Self>,
        root: &Path,
        workload: WorkloadId,
        target: &crate::workload::PublicationTarget,
        node: NodeId,
    ) -> io::Result<Remote> {
        let path = path(root, workload, target.attempt);
        let config: Configuration = private_read(&path)?;
        config.validate()?;
        if config.workload != workload
            || config.target != *target
            || config.node != node
            || config.expires <= now()?
        {
            return Err(io::Error::other(
                "remote route capability is missing, expired, or belongs to another attempt",
            ));
        }
        Ok(Remote {
            client: Arc::clone(self),
            path,
            workload,
            target: target.clone(),
            node,
            root: root.to_owned(),
        })
    }
}

#[derive(Clone)]
pub(crate) struct Remote {
    client: Arc<Client>,
    path: PathBuf,
    workload: WorkloadId,
    target: crate::workload::PublicationTarget,
    node: NodeId,
    root: PathBuf,
}
impl Remote {
    pub fn connect(&self, port: NonZeroU16, stop: Arc<AtomicBool>) -> io::Result<UnixStream> {
        let config: Configuration = private_read(&self.path)?;
        config.validate()?;
        if config.workload != self.workload
            || config.target != self.target
            || config.node != self.node
            || config.expires <= now()?
        {
            return Err(io::Error::other(
                "remote route capability expired or changed identity",
            ));
        }
        let credential = config
            .ports
            .get(&port)
            .ok_or_else(|| io::Error::other("port not authorized by remote route"))?;
        let mut tls = pki::client(
            &config.cluster,
            Some((&credential.certificate, &credential.key)),
        )?;
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let name = rustls::pki_types::ServerName::try_from(pki::worker_name(config.node))
            .map_err(io::Error::other)?;
        let (socket, bridge) = UnixStream::pair()?;
        bridge.set_nonblocking(true)?;
        socket.set_read_timeout(Some(forwarding::CONNECT_TIMEOUT))?;
        socket.set_write_timeout(Some(forwarding::CONNECT_TIMEOUT))?;
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        let root = self.root.clone();
        self.client.0.spawn(async move {
            let result=async {
                let transport=super::p2p::connect_data(&root,config.ingress).await?;
                let stream=TlsConnector::from(Arc::new(tls)).connect(name,transport).await?;
                if stream.get_ref().1.alpn_protocol()!=Some(ALPN) {return Err(io::Error::other("worker ingress ALPN mismatch"));}
                Ok::<_,io::Error>(stream)
            };
            let result=tokio::time::timeout(forwarding::CONNECT_TIMEOUT,result).await.map_err(io::Error::other).and_then(|result|result);
            match result {
                Ok(mut stream)=>{
                    let Ok(mut bridge)=tokio::net::UnixStream::from_std(bridge) else {return;};
                    if send.send(Ok(())).is_err() {return;}
                    let cancelled=async {while !stop.load(Ordering::Acquire) {tokio::time::sleep(Duration::from_millis(50)).await;}};
                    tokio::select! { _=cancelled=>{}, _=tokio::time::sleep(SESSION_LIFETIME)=>{}, _=tokio::io::copy_bidirectional(&mut stream,&mut bridge)=>{} }
                }
                Err(error)=>{let _=send.send(Err(error));}
            }
        });
        receive
            .recv_timeout(forwarding::CONNECT_TIMEOUT + Duration::from_millis(100))
            .map_err(io::Error::other)??;
        Ok(socket)
    }
}

#[cfg(test)]
mod tests;
