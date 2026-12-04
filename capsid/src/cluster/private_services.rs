use std::{
    fs,
    num::NonZeroU64,
    path::{Path, PathBuf},
};

use capsid_client::Stream;
use capsid_host::{
    ServiceTask, StateLayout,
    net::{self, read_frame, write_frame},
};
use capsid_identity::PeerDigest;
use capsid_model::{
    AttemptId, InstanceId, NodeId, ServiceId,
    cluster::{Role, WorkerSession},
    private_network::ConnectRequest,
};
use capsid_protocol::forwarding;
use capsid_store::{
    Backends, ControllerStore, WorkerJournal,
    node::{Capability, Ingress, Report},
};
use serde::{Deserialize, Serialize};
use tokio::{net::UnixStream, sync::watch};

use super::{backend::Backend, dispatch::{Reply, Worker}, transport};
use capsid_cluster_registry::Registry;
use capsid_membership::{load_membership, p2p};
use capsid_cluster_protocol::Route;
use capsid_attempt::private_network;
use capsid_error::{Error, Result};

pub(crate) const ALPN: &[u8] = b"capsid-private-service-v1";
const PLAN_MS: u64 = 5_000;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Dial {
    source_session: WorkerSession,
    destination_session: WorkerSession,
    source: ConnectRequest,
    service: ServiceId,
    instance: InstanceId,
    attempt: AttemptId,
    ingress: Ingress,
    expires_ms: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum PrivateServiceRequest {
    Connect {
        session: WorkerSession,
        source: ConnectRequest,
    },
    Check {
        session: WorkerSession,
        source_peer: PeerDigest,
        dial: Box<Dial>,
    },
}

pub(crate) fn require(store: &ControllerStore, root: &Path, node: NodeId) -> Result<()> {
    let denied = || {
        Error::denied(
            "private worker requires online private-service capability and direct ingress",
        )
    };
    let report = super::require_online_worker(store, root, node, &[Capability::PrivateNetworks])
        .map_err(|error| denied().with_source(error))?;
    if !report.serves_private_networks() {
        return Err(denied());
    }
    Ok(())
}

pub(crate) fn execute(worker: Worker<'_>, request: PrivateServiceRequest) -> Result<Reply> {
    match request {
        PrivateServiceRequest::Connect { session, source } => {
            connect(worker, session, source).map(|dial| Reply::Dial(Box::new(dial)))
        }
        PrivateServiceRequest::Check {
            session,
            source_peer,
            dial,
        } => check(worker, session, &source_peer, &dial).map(|()| Reply::Empty),
    }
}

fn authenticate(
    registry: &mut Registry,
    peer: &PeerDigest,
    session: WorkerSession,
    epoch: NonZeroU64,
) -> Result<()> {
    registry.with_execution(peer, session, epoch, |report| {
        if report.serves_private_networks() {
            Ok(())
        } else {
            Err(Error::denied(
                "worker has no direct private-service capability",
            ))
        }
    })
}

fn connect(worker: Worker<'_>, session: WorkerSession, source: ConnectRequest) -> Result<Dial> {
    let Worker {
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    authenticate(registry, peer, session, epoch)?;
    let Backends {
        service,
        instances: targets,
    } = store.private_destinations(&source, Some(session.node))?;
    let nodes = registry.nodes(epoch, capsid_host::boot_time()?.ms)?;
    let (target, node) = targets
        .into_iter()
        .find_map(|target| {
            let node = nodes.iter().find(|node| {
                Some(node.id) == target.worker
                    && node.serves(&[Capability::PrivateNetworks])
                    && node
                        .report
                        .as_ref()
                        .is_some_and(Report::serves_private_networks)
            })?;
            Some((target, node))
        })
        .ok_or_else(|| {
            Error::denied("private service has no ready backend with a connected worker gateway")
        })?;
    let agent = node
        .agent
        .ok_or_else(|| Error::denied("private backend has no active worker session"))?;
    let ingress = node
        .report
        .as_ref()
        .ok_or_else(|| Error::denied("private backend has no capacity report"))?
        .ingress
        .ok_or_else(|| Error::denied("private backend has no ingress"))?;
    Ok(Dial {
        source_session: session,
        destination_session: WorkerSession {
            cluster: session.cluster,
            node: node.id,
            agent,
            controller_epoch: epoch,
        },
        source,
        service,
        instance: target.id,
        attempt: target.attempt,
        ingress,
        expires_ms: now.after(PLAN_MS).as_ms(),
    })
}

fn check(
    worker: Worker<'_>,
    session: WorkerSession,
    source_peer: &PeerDigest,
    dial: &Dial,
) -> Result<()> {
    let Worker {
        registry,
        store,
        peer,
        epoch,
        now,
        ..
    } = worker;
    authenticate(registry, peer, session, epoch)?;
    authenticate(registry, source_peer, dial.source_session, epoch)?;
    if session != dial.destination_session {
        return Err(Error::denied(
            "private route belongs to another destination session",
        ));
    }

    let remaining = now.until(dial.expires_ms);
    if remaining == 0 || remaining > PLAN_MS {
        return Err(Error::denied("private connection authorization expired"));
    }

    let target = store.check_private_destination(
        &dial.source,
        dial.source_session.node,
        dial.service,
        dial.instance,
        dial.attempt,
    )?;
    if target.worker != Some(session.node) {
        return Err(Error::denied("private backend belongs to another worker"));
    }
    Ok(())
}

async fn control<T: serde::de::DeserializeOwned>(
    root: &Path,
    request: &PrivateServiceRequest,
) -> Result<T> {
    let member = load_membership(root, Role::Worker)?;
    tokio::time::timeout(
        forwarding::CONNECT_TIMEOUT,
        capsid_cluster_protocol::request(
            root,
            &member.cluster,
            Some(member.credentials()),
            Route::Private,
            request,
        ),
    )
    .await
    .map_err(|_| Error::timed_out("private authorization timed out"))?
}

pub(crate) fn socket(root: &Path) -> PathBuf {
    root.join("private.sock")
}

pub(crate) struct Gateway {
    current: watch::Sender<Option<WorkerSession>>,
    task: ServiceTask<Error>,
}

impl Gateway {
    pub(crate) fn start(root: PathBuf) -> Result<Self> {
        let path = socket(&root);
        let listener = net::bind_owned_socket(&path)?;
        let (current, session) = watch::channel(None);
        let task = ServiceTask::spawn("private worker gateway", move |stop| async move {
            let result = net::serve_connections(
                listener,
                forwarding::MAX_CONNECTIONS,
                stop,
                "private service connection denied or failed",
                move |stream| {
                    let root = root.clone();
                    let session = *session.borrow();
                    async move { outgoing(&root, stream, session).await }
                },
            )
            .await;
            fs::remove_file(path)?;
            Ok(result?)
        });
        Ok(Self { current, task })
    }

    pub(crate) fn update(&self, session: Option<WorkerSession>) {
        self.current.send_replace(session);
    }

    pub(crate) fn context(&self) -> watch::Receiver<Option<WorkerSession>> {
        self.current.subscribe()
    }

    pub(crate) fn check(&self) -> Result<()> {
        Ok(self.task.check()?)
    }

    pub(crate) async fn shutdown(self) -> Result<()> {
        self.task.shutdown().await
    }
}

async fn outgoing(
    root: &Path,
    mut stream: UnixStream,
    session: Option<WorkerSession>,
) -> Result<()> {
    let session = session.ok_or_else(|| Error::denied("private source worker is disconnected"))?;
    let source: ConnectRequest = capsid_host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "private connection request",
        read_frame(&mut stream),
    )
    .await??;
    let instance =
        WorkerJournal::open(&root.worker_db())?.find_execution_instance(source.instance)?;
    if instance.worker != Some(session.node) {
        return Err(Error::denied("private source belongs to another worker"));
    }

    private_network::verify_source(root, &instance, &source)?;
    let dial: Dial = control(
        root,
        &PrivateServiceRequest::Connect {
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
        return Err(Error::denied(
            "controller returned a different private caller or destination",
        ));
    }

    let member = load_membership(root, Role::Worker)?;
    let mut remote = capsid_host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "private worker connection",
        async {
            let socket = p2p::connect_data(root, dial.ingress).await?;
            let mut remote = capsid_cluster_protocol::connect_worker(
                &member.cluster,
                member.credentials(),
                dial.destination_session.node,
                ALPN,
                socket,
            )
            .await?;
            write_frame(&mut remote, &dial).await?;
            let accepted: forwarding::Response = read_frame(&mut remote).await?;
            accepted.verify(dial.attempt).map_err(|error| {
                Error::denied("private backend rejected the connection").with_source(error)
            })?;
            Ok::<_, Error>(remote)
        },
    )
    .await??;
    write_frame(
        &mut stream,
        &forwarding::Response::new(source.attempt, true),
    )
    .await?;
    Ok(net::relay(&mut stream, &mut remote).await?)
}

pub(crate) async fn incoming<T>(
    root: PathBuf,
    mut stream: tokio_rustls::server::TlsStream<T>,
    current: watch::Receiver<Option<WorkerSession>>,
) -> Result<()>
where
    T: Stream + 'static,
{
    let session = (*current.borrow())
        .ok_or_else(|| Error::denied("private destination worker is disconnected"))?;
    let source_peer = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|c| c.first())
        .map(|c| PeerDigest::of(c.as_ref()))
        .ok_or_else(|| Error::denied("private source worker certificate required"))?;
    let dial: Dial = capsid_host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "private connection plan",
        read_frame(&mut stream),
    )
    .await??;
    control::<()>(
        &root,
        &PrivateServiceRequest::Check {
            session,
            source_peer,
            dial: Box::new(dial.clone()),
        },
    )
    .await?;
    let attempt = dial.attempt;
    let guest = tokio::task::spawn_blocking(move || guest(&root, &dial)).await??;
    let mut guest = UnixStream::from_std(guest)?;
    write_frame(&mut stream, &forwarding::Response::new(attempt, true)).await?;
    Ok(net::relay(&mut stream, &mut guest).await?)
}

fn guest(root: &Path, dial: &Dial) -> Result<std::os::unix::net::UnixStream> {
    let backend = Backend {
        node: dial.destination_session.node,
        instance: dial.instance,
        attempt: dial.attempt,
        port: dial.source.port,
    };
    backend.open(root, |running| {
        if running.config.spec != running.instance.spec
            || running.status.attempt != dial.attempt
            || running.status.host_boot_id != capsid_host::boot_id()?
            || !capsid_host::process_is_live(&running.status.supervisor)?
            || !running
                .config
                .spec
                .private_network
                .as_ref()
                .is_some_and(|network| network.provide.iter().any(|p| p.port == dial.source.port))
        {
            return Err(Error::denied(
                "private destination requires the current ready application VM",
            ));
        }
        Ok(())
    })
}
