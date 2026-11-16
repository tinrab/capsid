use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    net::SocketAddr,
    num::NonZeroU16,
    os::{fd::AsFd, unix::net::UnixStream},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};

use cell_protocol::forwarding;
use serde::{Deserialize, Serialize};
use tokio::{net::TcpListener, sync::watch};
use tokio_rustls::TlsAcceptor;

use super::{
    Endpoint, Identity, Info,
    attachments::direct,
    backend::Backend,
    digest,
    membership::load_membership,
    now,
    p2p::{self, Origin},
    pki, private_read, private_services,
    sessions::Session,
};
use crate::{
    client::Stream,
    domain::{AttemptId, ClusterId, InstanceId, NodeId, PublishedPort, RevisionId, WorkloadId},
    error::{Category, Error, Result},
    host::{self, IgnoreNotFound, ServiceTask},
    net::{self, SESSION_LIFETIME},
    node::{Ingress, Inspection},
    supervisor, versions,
    workload::PublicationTarget,
};

pub(crate) const ALPN: &[u8] = b"cell-service-ingress-v1";
const TTL: i64 = 300;
const SCOPE: &str = "ingress";
const MAX_CONNECTIONS: usize = 16;
const REMOTE_HANDOFF_GRACE: Duration = Duration::from_millis(100);
const REMOTE_STOP_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) fn capable(report: &Inspection) -> bool {
    report.ingress.is_some_and(|ingress| {
        ingress.available() && ingress.version() == versions::CLUSTER && ingress.validate().is_ok()
    })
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
        pki::grant_uri(
            self.cluster,
            SCOPE,
            &[
                &self.node,
                &self.workload,
                &self.revision,
                &self.instance,
                &self.attempt,
                &self.port,
            ],
        )
    }

    fn from_certificate(der: &[u8]) -> Result<(Self, i64)> {
        let certificate = pki::Grant::read(der)?;
        let (cluster, fields) = certificate.fields(SCOPE)?;
        let [node, workload, revision, instance, attempt, port] = fields.as_slice() else {
            return Err(Error::denied(
                "certificate does not authorize service ingress",
            ));
        };
        let grant = Self {
            cluster,
            node: pki::field(node)?,
            workload: pki::field(workload)?,
            revision: pki::field(revision)?,
            instance: pki::field(instance)?,
            attempt: pki::field(attempt)?,
            port: pki::field(port)?,
        };
        if grant.uri() != certificate.uri {
            return Err(Error::denied("noncanonical ingress grant"));
        }
        Ok((grant, certificate.expires_at))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Configuration {
    pub(crate) cluster: Info,
    pub(crate) node: NodeId,
    ingress: Ingress,
    pub(crate) workload: WorkloadId,
    pub(crate) target: PublicationTarget,
    pub(crate) expires: i64,
    ports: BTreeMap<NonZeroU16, pki::Issued>,
}

impl Configuration {
    pub(crate) fn install(&self, root: &Path) -> Result<()> {
        self.validate()?;
        let file = path(root, self.workload, self.target.attempt);
        host::private_directory(
            file.parent()
                .ok_or_else(|| Error::internal("ingress route has no parent"))?,
        )?;
        let bytes = serde_json::to_vec(self)?;
        if fs::read(&file).ok().as_deref() != Some(bytes.as_slice()) {
            host::atomic_json(&file, self)?;
        }
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        self.ingress.validate()?;
        if self.ingress.version() != versions::CLUSTER || !self.ingress.available() {
            return Err(Error::invalid("unsupported or unavailable ingress route"));
        }

        if self.ports.is_empty() {
            return Err(Error::invalid("ingress route has no declared ports"));
        }

        for (port, credential) in &self.ports {
            let der = pki::certificates(&credential.certificate)?;
            let leaf = der
                .first()
                .ok_or_else(|| Error::internal("ingress route has no certificate"))?;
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
                return Err(Error::internal(
                    "ingress certificate does not match its route identity or port",
                ));
            }
        }
        Ok(())
    }
}

pub(crate) fn export(
    root: &Path,
    workload: WorkloadId,
    target: &PublicationTarget,
    ports: &[PublishedPort],
) -> Result<Configuration> {
    let mut config: Configuration = private_read(&path(root, workload, target.attempt))?;
    config.validate()?;
    if config.workload != workload || config.target != *target || config.expires <= now()? {
        return Err(Error::internal(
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
        return Err(Error::internal(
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
    targets: &[PublicationTarget],
) -> Result<()> {
    let directory = root
        .join("publishers")
        .join(workload.to_string())
        .join("ingress");
    let Some(entries) = fs::read_dir(&directory).ignore_not_found()? else {
        return Ok(());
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
            fs::remove_file(file)?;
            continue;
        }

        let attempt: AttemptId = file
            .file_stem()
            .and_then(|name| name.to_str())
            .and_then(|name| name.parse().ok())
            .ok_or_else(|| Error::internal("unrecognized ingress credential filename"))?;
        if file.extension().is_none_or(|extension| extension != "json")
            || !entry.file_type()?.is_file()
        {
            return Err(Error::internal("unrecognized ingress credential entry"));
        }
        if !targets.iter().any(|target| target.attempt == attempt) {
            fs::remove_file(file)?;
        }
    }
    Ok(host::sync_directory(directory)?)
}

pub(crate) fn prepare(
    root: &Path,
    workload: WorkloadId,
    target: &PublicationTarget,
    node: NodeId,
    ingress: Ingress,
    ports: &[PublishedPort],
) -> Result<()> {
    let identity: Identity = private_read(&root.join("cluster/identity.json"))?;
    let current = now()?;
    let path = path(root, workload, target.attempt);
    let wanted: BTreeSet<_> = ports.iter().map(|p| p.guest_port).collect();
    match private_read::<Configuration>(&path) {
        Ok(old)
            if old.cluster.id == identity.info.id
                && old.node == node
                && old.ingress == ingress
                && old.workload == workload
                && old.target == *target
                && old.expires > current + 60
                && old.ports.keys().copied().collect::<BTreeSet<_>>() == wanted =>
        {
            return Ok(());
        }
        Ok(_) => {}
        Err(error) if error.category() == Category::NotFound => {}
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
        credentials.insert(
            port,
            pki::issue_grant(&identity, grant.uri(), current - 30, current + TTL)?,
        );
    }

    host::private_directory(
        path.parent()
            .ok_or_else(|| Error::internal("ingress credential has no parent"))?,
    )?;
    Ok(host::atomic_json(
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
    )?)
}

pub(crate) fn server_capable(root: &Path) -> Result<bool> {
    let membership = load_membership(root)?;
    Ok(pki::serves_worker_name(
        &membership.certificate.certificate,
        membership.certificate.member.node,
    )?)
}

pub(crate) async fn listen(
    root: PathBuf,
    endpoint: Endpoint,
    direct: Option<direct::worker::Context>,
    private: Option<watch::Receiver<Option<Session>>>,
) -> Result<ServiceTask> {
    if !server_capable(&root)? {
        return Err(Error::unsupported(
            "worker certificate lacks ingress identity; upgrade the controller and renew credentials",
        ));
    }

    let listener = TcpListener::bind(SocketAddr::from(endpoint)).await?;
    Ok(ServiceTask::spawn("worker ingress listener", move |stop| {
        net::serve_connections(
            listener,
            MAX_CONNECTIONS,
            stop,
            "worker ingress",
            move |socket| serve(root.clone(), socket, direct.clone(), private.clone(), None),
        )
    }))
}

pub(crate) async fn serve<T>(
    root: PathBuf,
    socket: T,
    direct: Option<direct::worker::Context>,
    private: Option<watch::Receiver<Option<Session>>>,
    origin: Option<Origin>,
) -> Result<()>
where
    T: Stream + AsFd + 'static,
{
    let membership = load_membership(&root)?;
    let mut config = pki::node_server(
        &membership.cluster,
        &membership.certificate.certificate,
        &membership.key,
        vec![ALPN.to_vec()],
    )?;
    if private.is_some() {
        config.alpn_protocols.push(private_services::ALPN.to_vec());
    }

    if direct.is_some() {
        config.alpn_protocols.push(direct::ALPN.to_vec());
    }

    let stream = host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "ingress TLS accept",
        TlsAcceptor::from(Arc::new(config)).accept(socket),
    )
    .await??;
    if stream.get_ref().1.alpn_protocol() == Some(private_services::ALPN) {
        if let Some(origin) = &origin {
            let certificate = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|c| c.first())
                .ok_or_else(|| Error::denied("private source certificate missing"))?;
            origin.worker(&digest(certificate.as_ref()))?;
        }

        let private = private.ok_or_else(|| Error::unsupported("private services unavailable"))?;
        // Each protocol's handler is large; boxing keeps this dispatcher small.
        return Box::pin(private_services::incoming(root, stream, private)).await;
    }

    if stream.get_ref().1.alpn_protocol() == Some(direct::ALPN) {
        let direct = direct.ok_or_else(|| Error::unsupported("direct attachments unavailable"))?;
        return Box::pin(direct::worker::serve(root, stream, direct, origin)).await;
    }

    if stream.get_ref().1.alpn_protocol() != Some(ALPN) {
        return Err(Error::denied("ingress ALPN required"));
    }

    if let Some(origin) = &origin {
        origin.proxy(None)?;
    }

    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .ok_or_else(|| Error::denied("ingress client certificate required"))?;
    let (grant, expires) = Grant::from_certificate(certificate.as_ref())?;
    if grant.cluster != membership.cluster.id || grant.node != membership.certificate.member.node {
        return Err(Error::denied(
            "ingress grant belongs to another worker or cluster",
        ));
    }

    let remaining = expires - now()?;
    if remaining <= 0 || remaining > TTL + 30 {
        return Err(Error::denied("ingress grant lifetime is invalid"));
    }

    let guest = tokio::task::spawn_blocking(move || guest(&root, &grant)).await??;
    let mut guest = tokio::net::UnixStream::from_std(guest)?;
    let mut stream = stream;
    // Certificate expiry bounds new admissions. Established TCP sessions survive refresh.
    Ok(net::relay(&mut stream, &mut guest).await?)
}

fn guest(root: &Path, grant: &Grant) -> Result<UnixStream> {
    let backend = Backend {
        node: grant.node,
        instance: grant.instance,
        attempt: grant.attempt,
        port: grant.port,
    };
    backend.open(root, |running| {
        if running.instance.publisher != Some(grant.workload)
            || !running
                .instance
                .spec
                .published_ports
                .iter()
                .any(|port| port.guest_port == grant.port)
            || running.config.publisher != Some(grant.workload)
            || !matches!(running.config.purpose, supervisor::Purpose::Application)
        {
            return Err(Error::denied(
                "ingress grant differs from accepted execution ownership",
            ));
        }
        Ok(())
    })
}

// Remote routes are opened from the thread-based publication relay, which has no
// runtime of its own, so the client owns one.
pub(crate) struct Client(Option<tokio::runtime::Runtime>);

impl Drop for Client {
    fn drop(&mut self) {
        // The last route can be dropped inside an async task, where a blocking
        // runtime shutdown would panic.
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

impl Client {
    pub fn create() -> Result<Arc<Self>> {
        Ok(Arc::new(Self(Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?,
        ))))
    }

    pub fn endpoint(
        self: &Arc<Self>,
        root: &Path,
        workload: WorkloadId,
        target: &PublicationTarget,
        node: NodeId,
    ) -> Result<Remote> {
        let path = path(root, workload, target.attempt);
        let config: Configuration = private_read(&path)?;
        config.validate()?;
        if config.workload != workload
            || config.target != *target
            || config.node != node
            || config.expires <= now()?
        {
            return Err(Error::denied(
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
    target: PublicationTarget,
    node: NodeId,
    root: PathBuf,
}

impl Remote {
    pub fn connect(&self, port: NonZeroU16, stop: Arc<AtomicBool>) -> Result<UnixStream> {
        let config: Configuration = private_read(&self.path)?;
        config.validate()?;
        if config.workload != self.workload
            || config.target != self.target
            || config.node != self.node
            || config.expires <= now()?
        {
            return Err(Error::denied(
                "remote route capability expired or changed identity",
            ));
        }

        let credential = config
            .ports
            .get(&port)
            .ok_or_else(|| Error::denied("port not authorized by remote route"))?;
        let (socket, bridge) = UnixStream::pair()?;
        bridge.set_nonblocking(true)?;
        socket.set_read_timeout(Some(forwarding::CONNECT_TIMEOUT))?;
        socket.set_write_timeout(Some(forwarding::CONNECT_TIMEOUT))?;
        let (send, receive) = mpsc::sync_channel(1);
        let root = self.root.clone();
        let credential = credential.clone();
        let runtime = self
            .client
            .0
            .as_ref()
            .ok_or_else(|| Error::internal("remote route client stopped"))?;
        runtime.spawn(async move {
            let connecting = async {
                let transport = p2p::connect_data(&root, config.ingress).await?;
                pki::connect_worker(
                    &config.cluster,
                    credential.credentials(),
                    config.node,
                    ALPN,
                    transport,
                )
                .await
            };
            let connected = host::with_deadline(
                forwarding::CONNECT_TIMEOUT,
                "worker ingress connection",
                connecting,
            )
            .await
            .map_err(Error::from)
            .flatten();
            match connected {
                Ok(stream) => forward_remote(stream, bridge, send, stop).await,
                Err(error) => {
                    let _ = send.send(Err(error));
                }
            }
        });
        receive
            .recv_timeout(forwarding::CONNECT_TIMEOUT + REMOTE_HANDOFF_GRACE)
            .map_err(|_| Error::timed_out("worker ingress connection timed out"))??;
        Ok(socket)
    }
}

async fn forward_remote(
    mut stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    bridge: UnixStream,
    send: mpsc::SyncSender<Result<()>>,
    stop: Arc<AtomicBool>,
) {
    let Ok(mut bridge) = tokio::net::UnixStream::from_std(bridge) else {
        return;
    };
    if send.send(Ok(())).is_err() {
        return;
    }

    let stopped = async {
        while !stop.load(Ordering::Acquire) {
            tokio::time::sleep(REMOTE_STOP_INTERVAL).await;
        }
    };
    tokio::select! {
        () = stopped => {}
        () = tokio::time::sleep(SESSION_LIFETIME) => {}
        _ = tokio::io::copy_bidirectional(&mut stream, &mut bridge) => {}
    }
}

#[cfg(test)]
mod tests;
