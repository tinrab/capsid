//! Private TCP streams use worker mTLS and fresh authorization at both gateways.

use super::{
    attachments::direct::{read, write},
    pki,
    registry::Registry,
    sessions::Session,
    transport,
    worker::load_membership,
};
use crate::{
    domain::{AttemptId, InstanceId, NodeId, ServiceId},
    private_network::ConnectRequest,
    store::{ControllerStore, WorkerJournal},
};
use axum::http::Method;
use cell_protocol::{forwarding, read_frame, write_frame};
use serde::{Deserialize, Serialize};
use std::{
    io,
    num::NonZeroU64,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{
    net::{TcpStream, UnixListener, UnixStream},
    sync::{Semaphore, watch},
    task::JoinSet,
};
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;

pub(super) const ALPN: &[u8] = b"cell-private-service-v1";
const PLAN_MILLIS: u64 = 5_000;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Dial {
    source_session: Session,
    destination_session: Session,
    source: ConnectRequest,
    service: ServiceId,
    instance: InstanceId,
    attempt: AttemptId,
    endpoint: std::net::SocketAddr,
    expires_ms: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Connect {
        session: Session,
        source: ConnectRequest,
    },
    Check {
        session: Session,
        source_peer: String,
        dial: Box<Dial>,
    },
}

fn denied(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, reason)
}

pub(crate) fn capable(report: &crate::node::Inspection) -> bool {
    report.private_network_version == Some(crate::private_network::VERSION)
        && report.ingress.is_some_and(|ingress| {
            ingress.version == super::ingress::VERSION
                && super::Endpoint::try_from(ingress.endpoint).is_ok()
        })
}

/// Admission uses current advertised reachability, before acquiring images.
pub(crate) fn require(root: &Path, node: NodeId) -> io::Result<()> {
    let (_, nodes) = super::worker_inventory(root)?
        .ok_or_else(|| denied("private worker requires a cluster"))?;
    if !nodes.iter().any(|n| {
        n.id == node
            && n.availability == super::Availability::Online
            && n.report.as_ref().is_some_and(capable)
    }) {
        return Err(denied(
            "private worker requires online private-service capability and direct ingress",
        ));
    }
    Ok(())
}

pub(super) fn execute(
    root: &Path,
    store: &ControllerStore,
    registry: &mut Registry<'_>,
    peer: &str,
    epoch: NonZeroU64,
    body: &[u8],
) -> io::Result<Vec<u8>> {
    let request: Request =
        serde_json::from_slice(body).map_err(|_| denied("invalid private-service request"))?;
    let authenticate = |registry: &mut Registry<'_>, peer: &str, session| {
        registry.with_execution(peer, session, epoch, |report| {
            if capable(report) {
                Ok(())
            } else {
                Err(denied("worker has no direct private-service capability"))
            }
        })
    };
    match request {
        Request::Connect { session, source } => {
            authenticate(registry, peer, session)?;
            let (service, targets) = store
                .private_destinations(&source, Some(session.node))
                .map_err(io::Error::other)?;
            let (_, nodes) =
                super::worker_inventory(root)?.ok_or_else(|| denied("cluster is unavailable"))?;
            let (target, target_node) = targets
                .into_iter()
                .find_map(|target| {
                    let node = nodes.iter().find(|n| {
                        Some(n.id) == target.worker
                            && n.availability == super::Availability::Online
                            && n.report.as_ref().is_some_and(capable)
                    })?;
                    Some((target, node))
                })
                .ok_or_else(|| {
                    denied("private service has no ready backend with a connected worker gateway")
                })?;
            let node = target_node.id;
            let agent = target_node
                .agent
                .ok_or_else(|| denied("private backend has no active worker session"))?;
            let report = target_node
                .report
                .as_ref()
                .ok_or_else(|| denied("private backend has no capacity report"))?;
            let endpoint = report
                .ingress
                .ok_or_else(|| denied("private backend has no ingress"))?
                .endpoint;
            serde_json::to_vec(&Dial {
                source_session: session,
                destination_session: Session {
                    node,
                    agent,
                    controller_epoch: epoch,
                },
                source,
                service,
                instance: target.id,
                attempt: target.attempt,
                endpoint,
                expires_ms: crate::host::unix_millis()?.saturating_add(PLAN_MILLIS),
            })
            .map_err(io::Error::other)
        }
        Request::Check {
            session,
            source_peer,
            dial,
        } => {
            authenticate(registry, peer, session)?;
            authenticate(registry, &source_peer, dial.source_session)?;
            if session != dial.destination_session {
                return Err(denied(
                    "private route belongs to another destination session",
                ));
            }
            let remaining = dial.expires_ms.saturating_sub(crate::host::unix_millis()?);
            if remaining == 0 || remaining > PLAN_MILLIS {
                return Err(denied("private connection authorization expired"));
            }
            let target = store
                .check_private_destination(
                    &dial.source,
                    dial.source_session.node,
                    dial.service,
                    dial.instance,
                    dial.attempt,
                )
                .map_err(io::Error::other)?;
            if target.worker != Some(session.node) {
                return Err(denied("private backend belongs to another worker"));
            }
            serde_json::to_vec(&()).map_err(io::Error::other)
        }
    }
}

async fn control<T: serde::de::DeserializeOwned>(root: &Path, request: &Request) -> io::Result<T> {
    let member = load_membership(root)?;
    tokio::time::timeout(
        forwarding::CONNECT_TIMEOUT,
        transport::request(
            &member.cluster,
            Some((&member.certificate.certificate, &member.key)),
            Method::POST,
            "/worker/v1/private",
            request,
        ),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "private authorization timed out"))?
}

pub(crate) fn socket(root: &Path) -> PathBuf {
    root.join("private.sock")
}

pub(super) struct Task {
    current: watch::Sender<Option<Session>>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<io::Result<()>>,
}
impl Task {
    pub async fn start(root: PathBuf) -> io::Result<Self> {
        let path = socket(&root);
        match std::fs::symlink_metadata(&path) {
            Ok(metadata) => {
                if !metadata.file_type().is_socket()
                    || metadata.uid() != rustix::process::geteuid().as_raw()
                {
                    return Err(denied("private gateway path is not an owned socket"));
                }
                std::fs::remove_file(&path)?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let listener = UnixListener::bind(&path)?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
        let (current, session) = watch::channel(None);
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let task = tokio::spawn(async move {
            let permits = Arc::new(Semaphore::new(forwarding::MAX_CONNECTIONS));
            let errors = Arc::new(AtomicUsize::new(0));
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    _ = cancelled.cancelled() => break,
                    Some(_) = connections.join_next(), if !connections.is_empty() => {},
                    accepted = listener.accept() => {
                        let (stream, _) = accepted?;
                        let Ok(permit) = permits.clone().try_acquire_owned() else {
                            continue;
                        };
                        let root = root.clone();
                        let session = *session.borrow();
                        let errors = errors.clone();
                        connections.spawn(async move {
                            let _permit = permit;
                            if let Err(error) = outgoing(&root, stream, session).await {
                                let count = errors.fetch_add(1, Ordering::Relaxed);
                                if count < 16 {
                                    eprintln!("private service connection denied or failed: {error}");
                                } else if count == 16 {
                                    eprintln!("private service connection: further errors suppressed");
                                }
                            }
                        });
                    }
                }
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
            drop(listener);
            std::fs::remove_file(path)
        });
        Ok(Self {
            current,
            stop,
            task,
        })
    }
    pub fn update(&self, session: Option<Session>) {
        self.current.send_replace(session);
    }
    pub fn context(&self) -> watch::Receiver<Option<Session>> {
        self.current.subscribe()
    }
    pub fn check(&self) -> io::Result<()> {
        if self.task.is_finished() {
            Err(io::Error::other("private worker gateway stopped"))
        } else {
            Ok(())
        }
    }
    pub async fn shutdown(mut self) -> io::Result<()> {
        self.stop.cancel();
        (&mut self.task).await.map_err(io::Error::other)?
    }
}
impl Drop for Task {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}

async fn outgoing(root: &Path, mut stream: UnixStream, session: Option<Session>) -> io::Result<()> {
    let session = session.ok_or_else(|| denied("private source worker is disconnected"))?;
    let source: ConnectRequest =
        tokio::time::timeout(forwarding::CONNECT_TIMEOUT, read(&mut stream))
            .await
            .map_err(io::Error::other)??;
    let instance = WorkerJournal::open(&root.join("worker.db"))
        .map_err(io::Error::other)?
        .execution_instance(source.instance)?;
    if instance.worker != Some(session.node) {
        return Err(denied("private source belongs to another worker"));
    }
    crate::private_network::verify_source(root, &instance, &source)?;
    let dial: Dial = control(
        root,
        &Request::Connect {
            session,
            source: source.clone(),
        },
    )
    .await?;
    if dial.source_session != session
        || dial.source.instance != source.instance
        || dial.source.attempt != source.attempt
        || dial.source.address != source.address
        || dial.source.port != source.port
    {
        return Err(denied(
            "controller returned a different private caller or destination",
        ));
    }
    let member = load_membership(root)?;
    let mut config = pki::client(
        &member.cluster,
        Some((&member.certificate.certificate, &member.key)),
    )?;
    config.alpn_protocols = vec![ALPN.to_vec()];
    let name =
        rustls::pki_types::ServerName::try_from(pki::worker_name(dial.destination_session.node))
            .map_err(io::Error::other)?;
    let mut remote = tokio::time::timeout(forwarding::CONNECT_TIMEOUT, async {
        let socket = TcpStream::connect(dial.endpoint).await?;
        let mut remote = TlsConnector::from(Arc::new(config))
            .connect(name, socket)
            .await?;
        if remote.get_ref().1.alpn_protocol() != Some(ALPN) {
            return Err(denied("private worker ALPN mismatch"));
        }
        write(&mut remote, &dial).await?;
        let accepted: forwarding::Response = read(&mut remote).await?;
        if !accepted.accepted
            || accepted.version != forwarding::VERSION
            || accepted.attempt != dial.attempt.to_string()
        {
            return Err(denied("private backend rejected the connection"));
        }
        Ok::<_, io::Error>(remote)
    })
    .await
    .map_err(io::Error::other)??;
    write(
        &mut stream,
        &forwarding::Response {
            version: forwarding::VERSION,
            attempt: source.attempt.to_string(),
            accepted: true,
        },
    )
    .await?;
    super::ingress::relay(&mut stream, &mut remote).await
}

pub(super) async fn incoming(
    root: PathBuf,
    mut stream: tokio_rustls::server::TlsStream<TcpStream>,
    current: watch::Receiver<Option<Session>>,
) -> io::Result<()> {
    let session =
        (*current.borrow()).ok_or_else(|| denied("private destination worker is disconnected"))?;
    let source_peer = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|c| c.first())
        .map(|c| super::digest(c.as_ref()))
        .ok_or_else(|| denied("private source worker certificate required"))?;
    let dial: Dial = tokio::time::timeout(forwarding::CONNECT_TIMEOUT, read(&mut stream))
        .await
        .map_err(io::Error::other)??;
    control::<()>(
        &root,
        &Request::Check {
            session,
            source_peer,
            dial: Box::new(dial.clone()),
        },
    )
    .await?;
    let attempt = dial.attempt;
    let guest = tokio::task::spawn_blocking(move || guest(&root, &dial))
        .await
        .map_err(io::Error::other)??;
    let mut guest = UnixStream::from_std(guest)?;
    write(
        &mut stream,
        &forwarding::Response {
            version: forwarding::VERSION,
            attempt: attempt.to_string(),
            accepted: true,
        },
    )
    .await?;
    super::ingress::relay(&mut stream, &mut guest).await
}

fn guest(root: &Path, dial: &Dial) -> io::Result<std::os::unix::net::UnixStream> {
    use crate::{
        domain::ObservedState,
        host,
        supervisor::{self, SupervisorConfig},
    };
    let journal = WorkerJournal::open(&root.join("worker.db")).map_err(io::Error::other)?;
    let instance = journal.execution_instance(dial.instance)?;
    if journal.node_id().map_err(io::Error::other)? != dial.destination_session.node
        || instance.attempt != dial.attempt
        || instance.desired != crate::domain::DesiredState::Running
    {
        return Err(denied("private destination attempt is no longer active"));
    }
    let directory = root.join("attempts").join(dial.attempt.to_string());
    let config: SupervisorConfig = host::read_json(&directory.join("supervisor.json"))?;
    let status: supervisor::Snapshot = host::read_json(&directory.join("status.json"))?;
    if config.instance != dial.instance
        || config.attempt != dial.attempt
        || config.spec != instance.spec
        || status.attempt != dial.attempt
        || status.host_boot_id != host::boot_id()?
        || !host::process_is_live(&status.supervisor)?
        || !matches!(status.observed, ObservedState::Running { .. })
        || instance.spec.process.readiness.is_some()
            && !matches!(
                status.observed,
                ObservedState::Running {
                    application_ready: true,
                    ..
                }
            )
        || !config
            .spec
            .private_network
            .as_ref()
            .is_some_and(|a| a.provide.iter().any(|p| p.port == dial.source.port))
    {
        return Err(denied(
            "private destination requires the current ready application VM",
        ));
    }
    let mut guest = host::connect_vsock(
        &supervisor::vm_root(root, &config).join("vsock.sock"),
        forwarding::PORT,
        forwarding::CONNECT_TIMEOUT,
    )?;
    write_frame(
        &mut guest,
        &forwarding::Request {
            version: forwarding::VERSION,
            attempt: dial.attempt.to_string(),
            port: dial.source.port,
        },
    )?;
    let response: forwarding::Response = read_frame(&mut guest)?;
    if !response.accepted
        || response.version != forwarding::VERSION
        || response.attempt != dial.attempt.to_string()
    {
        return Err(denied("private guest rejected the connection"));
    }
    let stream: std::os::unix::net::UnixStream = guest.into_socket().into();
    stream.set_nonblocking(true)?;
    Ok(stream)
}
