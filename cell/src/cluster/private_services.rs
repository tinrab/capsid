use std::{
    fs,
    num::NonZeroU64,
    path::{Path, PathBuf},
};

use cell_model::{AttemptId, InstanceId, NodeId, ServiceId, time::UnixMillis};
use cell_protocol::forwarding;
use serde::{Deserialize, Serialize};
use tokio::{net::UnixStream, sync::watch};

use super::{
    Availability, backend::Backend, ingress, membership::load_membership, p2p, pki,
    registry::Registry, sessions::Session, transport, worker_inventory,
};
use crate::{
    client::Stream,
    cluster::{PeerDigest, transport::Route},
    error::{Error, Result},
    host::{self, ServiceTask, StateLayout},
    net::{self, read_frame, write_frame},
    node::{Capability, Ingress, Report},
    private_network::{self, ConnectRequest},
    store::{Backends, ControllerStore, WorkerJournal},
};

pub(crate) const ALPN: &[u8] = b"cell-private-service-v1";
const PLAN_MS: u64 = 5_000;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Dial {
    source_session: Session,
    destination_session: Session,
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
        session: Session,
        source: ConnectRequest,
    },
    Check {
        session: Session,
        source_peer: PeerDigest,
        dial: Box<Dial>,
    },
}

pub(crate) fn capable(report: &Report) -> bool {
    report.has(Capability::PrivateNetworks) && ingress::capable(report)
}

pub(crate) fn require(root: &Path, node: NodeId) -> Result<()> {
    let (_, nodes) = worker_inventory(root)?
        .ok_or_else(|| Error::denied("private worker requires a cluster"))?;
    if !nodes.iter().any(|n| {
        n.id == node
            && n.availability == Availability::Online
            && n.report.as_ref().is_some_and(capable)
    }) {
        return Err(Error::denied(
            "private worker requires online private-service capability and direct ingress",
        ));
    }
    Ok(())
}

pub(crate) fn execute(
    root: &Path,
    store: &ControllerStore,
    registry: &mut Registry<'_>,
    peer: &PeerDigest,
    epoch: NonZeroU64,
    request: PrivateServiceRequest,
) -> Result<Vec<u8>> {
    let authenticate = |registry: &mut Registry<'_>, peer: &PeerDigest, session| {
        registry.with_execution(peer, session, epoch, |report| {
            if capable(report) {
                Ok(())
            } else {
                Err(Error::denied(
                    "worker has no direct private-service capability",
                ))
            }
        })
    };
    match request {
        PrivateServiceRequest::Connect { session, source } => {
            authenticate(registry, peer, session)?;
            let Backends {
                service,
                instances: targets,
            } = store.private_destinations(&source, Some(session.node))?;
            let (_, nodes) =
                worker_inventory(root)?.ok_or_else(|| Error::denied("cluster is unavailable"))?;
            let (target, target_node) = targets
                .into_iter()
                .find_map(|target| {
                    let node = nodes.iter().find(|n| {
                        Some(n.id) == target.worker
                            && n.availability == Availability::Online
                            && n.report.as_ref().is_some_and(capable)
                    })?;
                    Some((target, node))
                })
                .ok_or_else(|| {
                    Error::denied(
                        "private service has no ready backend with a connected worker gateway",
                    )
                })?;
            let node = target_node.id;
            let agent = target_node
                .agent
                .ok_or_else(|| Error::denied("private backend has no active worker session"))?;
            let report = target_node
                .report
                .as_ref()
                .ok_or_else(|| Error::denied("private backend has no capacity report"))?;
            let ingress = report
                .ingress
                .ok_or_else(|| Error::denied("private backend has no ingress"))?;
            Ok(serde_json::to_vec(&Dial {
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
                ingress,
                expires_ms: UnixMillis::now().after(PLAN_MS).as_ms(),
            })?)
        }
        PrivateServiceRequest::Check {
            session,
            source_peer,
            dial,
        } => {
            authenticate(registry, peer, session)?;
            authenticate(registry, &source_peer, dial.source_session)?;
            if session != dial.destination_session {
                return Err(Error::denied(
                    "private route belongs to another destination session",
                ));
            }

            let remaining = UnixMillis::now().until(dial.expires_ms);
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
            Ok(serde_json::to_vec(&())?)
        }
    }
}

async fn control<T: serde::de::DeserializeOwned>(root: &Path, request: &PrivateServiceRequest) -> Result<T> {
    let member = load_membership(root)?;
    tokio::time::timeout(
        forwarding::CONNECT_TIMEOUT,
        transport::request(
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
    current: watch::Sender<Option<Session>>,
    task: ServiceTask,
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
            result
        });
        Ok(Self { current, task })
    }

    pub(crate) fn update(&self, session: Option<Session>) {
        self.current.send_replace(session);
    }

    pub(crate) fn context(&self) -> watch::Receiver<Option<Session>> {
        self.current.subscribe()
    }

    pub(crate) fn check(&self) -> Result<()> {
        self.task.check()
    }

    pub(crate) async fn shutdown(self) -> Result<()> {
        self.task.shutdown().await
    }
}

async fn outgoing(root: &Path, mut stream: UnixStream, session: Option<Session>) -> Result<()> {
    let session = session.ok_or_else(|| Error::denied("private source worker is disconnected"))?;
    let source: ConnectRequest = host::with_deadline(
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

    let member = load_membership(root)?;
    let mut remote = host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "private worker connection",
        async {
            let socket = p2p::connect_data(root, dial.ingress).await?;
            let mut remote = pki::connect_worker(
                &member.cluster,
                member.credentials(),
                dial.destination_session.node,
                ALPN,
                socket,
            )
            .await?;
            write_frame(&mut remote, &dial).await?;
            let accepted: forwarding::Response = read_frame(&mut remote).await?;
            accepted
                .verify(&dial.attempt.to_string())
                .map_err(|error| {
                    Error::denied("private backend rejected the connection").with_source(error)
                })?;
            Ok::<_, Error>(remote)
        },
    )
    .await??;
    write_frame(
        &mut stream,
        &forwarding::Response::new(source.attempt.to_string(), true),
    )
    .await?;
    Ok(net::relay(&mut stream, &mut remote).await?)
}

pub(crate) async fn incoming<T>(
    root: PathBuf,
    mut stream: tokio_rustls::server::TlsStream<T>,
    current: watch::Receiver<Option<Session>>,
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
    let dial: Dial = host::with_deadline(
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
    write_frame(
        &mut stream,
        &forwarding::Response::new(attempt.to_string(), true),
    )
    .await?;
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
            || running.status.host_boot_id != host::boot_id()?
            || !host::process_is_live(&running.status.supervisor)?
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
