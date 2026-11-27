use std::{
    convert::Infallible,
    future,
    net::SocketAddr,
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use cell_client::Stream;
use cell_host::{ServiceTask, StateLayout, diagnostic};
use cell_identity::{ControlTransport, Identity, PeerDigest};
use cell_model::time::UnixMillis;
use cell_p2p::Incoming;
use cell_protocol::reason;
use cell_store::{Leadership, ReplicatedConnection};
use hyper::{http::StatusCode, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

use super::{Context, HttpError, Operations, control, routes::handle};
use crate::{
    attachment::Broker,
    cluster::{
        controllers::{self, artifacts},
        p2p::{self, Network, PeerTraffic},
        peers,
        registry::Registry,
    },
    controller::ExecutionHandle,
    error::{self, Error, Result},
    netns::protection,
};

const MAX_CLIENTS: usize = 32;

const LEADERSHIP_RETRY: Duration = Duration::from_millis(250);

const CONTROLLER_IDLE: Duration = Duration::from_secs(30);

pub(crate) struct Listener {
    // Keeps the controller group running for as long as the cluster listens,
    // so per-request registry handles join it instead of starting their own.
    _registry: ReplicatedConnection,

    artifacts: ServiceTask<Error>,
    task: ServiceTask<Error>,
}

struct Accepting {
    context: Context,
    acceptor: TlsAcceptor,
    leadership: Leadership,
    epoch: AtomicU64,
    leading: AtomicBool,
    permits: Arc<Semaphore>,
}

impl Listener {
    pub(crate) async fn start(
        root: PathBuf,
        identity: Arc<Identity>,
        operations: Operations,
        execution: Arc<OnceLock<ExecutionHandle>>,
        attachments: Arc<Broker>,
    ) -> Result<Self> {
        if let Some(expected) = identity.info.libp2p
            && cell_p2p::Identity::load(&root.peer_directory())?.peer_id() != expected
        {
            return Err(Error::conflict(
                "controller peer key differs from its retained cluster identity",
            ));
        }

        let controller = root.controller_db();
        let registry = operations
            .run(move || Ok(ReplicatedConnection::open_registry(&controller)?))
            .await?;
        protection::publish(&root, [], None)?;
        let network = Network::start(&root, &identity.info, PeerTraffic::Control)?;
        let acceptor = TlsAcceptor::from(Arc::new(cell_identity::server(
            &identity,
            UnixMillis::now(),
        )?));
        let tcp = if identity.info.control_transport == ControlTransport::Libp2p {
            None
        } else {
            Some(TcpListener::bind(identity.endpoint.address()).await?)
        };
        let root = Arc::new(root);
        let epoch = {
            let (root, identity) = (Arc::clone(&root), Arc::clone(&identity));
            operations
                .run(move || initial_epoch(&root, &identity))
                .await?
        };
        let leadership = registry.leadership();
        let artifacts = {
            let root = root.as_ref().clone();
            let connections = Arc::new(controllers::ControllerConnections::new(&root));
            ServiceTask::spawn("controller artifact replication", move |_| async move {
                artifacts::run(root, connections).await;
                Ok(())
            })
        };
        let accepting = Accepting {
            leading: AtomicBool::new(leadership.is_leader()),
            context: Context {
                root,
                identity,
                operations,
                epoch,
                execution,
                attachments,
                transport_peer: None,
                transport_protocol: None,
                certificate: None,
                leading: false,
                leader: None,
            },
            acceptor,
            leadership,
            epoch: AtomicU64::new(epoch.get()),
            permits: Arc::new(Semaphore::new(MAX_CLIENTS)),
        };
        let task = ServiceTask::spawn("cluster listener", move |stop| {
            accepting.run(tcp, network, stop)
        });
        Ok(Self {
            _registry: registry,
            artifacts,
            task,
        })
    }

    pub(crate) async fn shutdown(self) {
        if let Err(error) = self.task.shutdown().await {
            diagnostic::error!("cluster listener shutdown: {}", reason::for_log(&error));
        }

        drop(self.artifacts);
    }
}

fn initial_epoch(root: &Path, identity: &Arc<Identity>) -> Result<NonZeroU64> {
    let controller = ReplicatedConnection::open_registry(&root.controller_db())?;
    if !controller.leader() {
        // Followers serve only controller traffic until they lead.
        return Ok(NonZeroU64::MIN);
    }
    match take_leadership(root, identity) {
        // A restarted controller can briefly believe it still leads.
        Err(error) if error::leader(&error).is_some() => Ok(NonZeroU64::MIN),
        result => result,
    }
}

fn take_leadership(root: &Path, identity: &Arc<Identity>) -> Result<NonZeroU64> {
    let mut registry = Registry::open(root, Arc::clone(identity))?;
    registry
        .connection
        .set_address(&SocketAddr::from(identity.endpoint).to_string())?;
    registry.next_controller_epoch()
}

impl Accepting {
    async fn run(
        self,
        tcp: Option<TcpListener>,
        mut network: Option<Network>,
        stop: CancellationToken,
    ) -> Result<()> {
        let mut clients = JoinSet::new();
        let mut changes = self.leadership.changes();
        let mut wanted = *changes.borrow_and_update();
        loop {
            let leading = self.leading.load(Ordering::Acquire);
            tokio::select! {
                () = stop.cancelled() => break,
                changed = changes.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    wanted = *changes.borrow_and_update();
                    if !wanted {
                        self.leading.store(false, Ordering::Release);
                    }
                }
                // A new leader fences the previous leader's worker sessions;
                // a failed attempt is retried while this controller leads.
                () = tokio::time::sleep(LEADERSHIP_RETRY), if wanted && !leading => {
                    self.lead().await;
                }
                accepted = accept_tcp(tcp.as_ref()) => {
                    let Ok((stream, _)) = accepted else { break };
                    self.serve(&mut clients, stream, None);
                }
                incoming = p2p::incoming(&mut network) => {
                    let Some(incoming) = incoming else { break };
                    self.serve_peer(&mut clients, incoming);
                }
                Some(_) = clients.join_next(), if !clients.is_empty() => {}
            }
        }

        clients.shutdown().await;
        if let Some(network) = network
            && let Err(error) = network.shutdown().await
        {
            diagnostic::error!(
                "controller peer runtime cleanup: {}",
                reason::for_log(&error)
            );
        }
        Ok(())
    }

    async fn lead(&self) {
        let (root, identity) = (
            Arc::clone(&self.context.root),
            Arc::clone(&self.context.identity),
        );
        match self
            .context
            .operations
            .run(move || take_leadership(&root, &identity))
            .await
        {
            Ok(epoch) => {
                self.epoch.store(epoch.get(), Ordering::Release);
                self.leading.store(true, Ordering::Release);
            }
            Err(error) if error::leader(&error).is_some() => {}
            Err(error) => diagnostic::error!("controller leadership: {}", reason::for_log(&error)),
        }
    }

    fn serve_peer(&self, clients: &mut JoinSet<()>, incoming: Incoming) {
        if !incoming.management {
            return;
        }

        let protocol = match incoming.protocol.as_str() {
            peers::CONTROL_PROTOCOL => peers::CONTROL_PROTOCOL,
            peers::BULK_PROTOCOL => peers::BULK_PROTOCOL,
            _ => return,
        };
        let peer = Some((control::Peer::new(incoming.peer), protocol));
        self.serve(clients, incoming.stream, peer);
    }

    fn serve<T: Stream + 'static>(
        &self,
        clients: &mut JoinSet<()>,
        stream: T,
        peer: Option<(control::Peer, &'static str)>,
    ) {
        let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
            return;
        };
        let mut context = self.context.clone();
        context.leading = self.leading.load(Ordering::Acquire);
        context.leader = self.leadership.leader_address();
        context.epoch =
            NonZeroU64::new(self.epoch.load(Ordering::Acquire)).unwrap_or(NonZeroU64::MIN);
        if let Some((peer, protocol)) = peer {
            context.transport_peer = Some(peer);
            context.transport_protocol = Some(protocol);
        }

        clients.spawn(client(stream, self.acceptor.clone(), context, permit));
    }
}

async fn client<T: Stream + 'static>(
    stream: T,
    acceptor: TlsAcceptor,
    context: Context,
    _permit: OwnedSemaphorePermit,
) {
    let _ = control::serve(stream, acceptor, context).await;
}

async fn accept_tcp(listener: Option<&TcpListener>) -> std::io::Result<(TcpStream, SocketAddr)> {
    match listener {
        Some(listener) => listener.accept().await,
        None => future::pending().await,
    }
}

pub(crate) async fn serve_connection<T: Stream + 'static>(
    stream: T,
    acceptor: TlsAcceptor,
    context: Context,
) -> Result<bool> {
    let stream = acceptor.accept(stream).await?;
    let leaf = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|values| values.first());
    let peer = leaf.map(|value| PeerDigest::of(value));
    let mut context = context;
    context.certificate = leaf.map(|value| Arc::new(value.to_vec()));
    // Only controllers reuse a connection, for their Raft and artifact
    // traffic; an idle one closes when no request header arrives in time.
    let controller =
        leaf.is_some_and(|value| controllers::authorize(&context.identity, value).is_ok());
    let upgraded = Arc::new(AtomicBool::new(false));
    let switched = Arc::clone(&upgraded);
    hyper::server::conn::http1::Builder::new()
        .keep_alive(controller)
        .timer(TokioTimer::new())
        .header_read_timeout(CONTROLLER_IDLE)
        .serve_connection(
            TokioIo::new(stream),
            service_fn(move |request| {
                let peer = peer.clone();
                let context = context.clone();
                let switched = Arc::clone(&switched);
                async move {
                    let response = handle(request, peer, context).await;
                    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
                        switched.store(true, Ordering::Release);
                    }
                    Ok::<_, Infallible>(response)
                }
            }),
        )
        .with_upgrades()
        .await
        .map_err(HttpError::from)?;
    Ok(upgraded.load(Ordering::Acquire))
}
