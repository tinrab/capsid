use std::{
    convert::Infallible,
    fs, future, io,
    net::SocketAddr,
    num::NonZeroU64,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use capsid_attachment::{Broker, direct};
use capsid_authority::{Authority, Leadership, ReplicatedConnection};
use capsid_client::Stream;
use capsid_cluster_protocol::{HttpError, INGRESS_ALPN, PRIVATE_SERVICE_ALPN};
use capsid_cluster_registry::Registry;
use capsid_controller::ExecutionHandle;
use capsid_core::{ErrorReport, IgnoreNotFound, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot, net, secret::Keyring, with_deadline};
use capsid_identity::{ControlTransport, Identity, PeerDigest};
use capsid_membership::p2p::{self, Network, PeerTraffic};
use capsid_model::time::UnixMillis;
use capsid_network::protection;
use capsid_p2p::Incoming;
use capsid_protocol::forwarding;
use hyper::{http::StatusCode, server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time,
};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

use crate::{
    controllers::{self, artifacts},
    transport::{Connection, Operations, control, hello, routes::handle},
};

const MAX_CLIENTS: usize = 256;

// What a connection for the worker on this host asks for.
const WORKER_PROTOCOLS: [&[u8]; 3] = [INGRESS_ALPN, PRIVATE_SERVICE_ALPN, direct::ALPN];

// Connections of other hosts to the worker on this one.
const MAX_INGRESS: usize = 1024;

const LEADERSHIP_RETRY: Duration = Duration::from_millis(250);

const CONTROLLER_IDLE: Duration = Duration::from_secs(30);

pub(crate) struct Listener {
    artifacts: ServiceTask<Error>,
    unsealing: ServiceTask<Error>,
    task: ServiceTask<Error>,
}

struct Accepting {
    connection: Connection,
    acceptor: TlsAcceptor,
    leadership: Leadership,
    epoch: AtomicU64,
    leading: AtomicBool,
    permits: Arc<Semaphore>,
    ingress: Arc<Semaphore>,
}

impl Listener {
    pub(crate) async fn start(
        root: StateRoot,
        authority: Authority,
        identity: Arc<Identity>,
        operations: Operations,
        execution: Arc<OnceLock<ExecutionHandle>>,
        attachments: Arc<Broker>,
        keyring: Keyring,
    ) -> Result<Self> {
        if let Some(expected) = identity.info.libp2p
            && capsid_p2p::Identity::load(&root.peer())?.peer_id() != expected
        {
            return Err(Error::conflict(
                "controller peer key differs from its retained cluster identity",
            ));
        }

        protection::publish(&root, [], None)?;
        let network = Network::start(&root, &identity.info, PeerTraffic::Control)?;
        let acceptor = TlsAcceptor::from(Arc::new(capsid_identity::server(
            &identity,
            UnixMillis::now(),
        )?));
        let tcp = match identity.endpoint {
            Some(endpoint) if identity.info.control_transport == ControlTransport::Tcp => {
                Some(TcpListener::bind(endpoint.address()).await?)
            }
            _ => None,
        };
        let local = bind_local(&root)?;
        let root = Arc::new(root);
        let epoch = {
            let (authority, identity) = (authority.clone(), Arc::clone(&identity));
            operations
                .run(move || initial_epoch(&authority, &identity))
                .await?
        };
        let leadership = authority.leadership();
        let connections = Arc::new(controllers::ControllerConnections::new(&root));
        let artifacts = {
            let (root, authority) = (root.as_ref().clone(), authority.clone());
            let connections = Arc::clone(&connections);
            ServiceTask::spawn("controller artifact replication", move |_| async move {
                artifacts::run(root, authority, connections).await;
                Ok(())
            })
        };
        let unsealing = {
            let (root, authority, keyring) =
                (root.as_ref().clone(), authority.clone(), keyring.clone());
            ServiceTask::spawn("keyring unsealing", move |_| async move {
                controllers::keyring::run(root, authority, connections, keyring).await;
                Ok(())
            })
        };
        let accepting = Accepting {
            leading: AtomicBool::new(leadership.is_leader()),
            connection: Connection {
                root,
                authority,
                identity,
                operations,
                epoch,
                execution,
                attachments,
                keyring,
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
            ingress: Arc::new(Semaphore::new(MAX_INGRESS)),
        };
        let task = ServiceTask::spawn("cluster listener", move |stop| {
            accepting.run(local, tcp, network, stop)
        });
        Ok(Self {
            artifacts,
            unsealing,
            task,
        })
    }

    pub(crate) async fn shutdown(self) {
        if let Err(error) = self.task.shutdown().await {
            diagnostic::error!("cluster listener shutdown: {}", error.report());
        }

        drop(self.artifacts);
        drop(self.unsealing);
    }
}

fn initial_epoch(authority: &Authority, identity: &Arc<Identity>) -> Result<NonZeroU64> {
    let controller = ReplicatedConnection::open_registry(authority)?;
    if !controller.leader() {
        // Followers serve only controller traffic until they lead.
        return Ok(NonZeroU64::MIN);
    }
    match take_leadership(authority, identity) {
        // A restarted controller can briefly believe it still leads.
        Err(error) if error.leader().is_some() => Ok(NonZeroU64::MIN),
        result => result,
    }
}

fn take_leadership(authority: &Authority, identity: &Arc<Identity>) -> Result<NonZeroU64> {
    let mut registry = Registry::open(authority, Arc::clone(identity))?;
    if let Some(endpoint) = identity.endpoint {
        registry.connection.set_address(&endpoint.to_string())?;
    }

    registry.next_controller_epoch()
}

impl Accepting {
    async fn run(
        self,
        local: UnixListener,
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
                () = time::sleep(LEADERSHIP_RETRY), if wanted && !leading => {
                    self.lead().await;
                }
                accepted = local.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    self.serve(&mut clients, stream, None);
                }
                accepted = accept_tcp(tcp.as_ref()) => {
                    let Ok((stream, _)) = accepted else { break };
                    self.serve_tcp(&mut clients, stream);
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
            diagnostic::error!("controller peer runtime cleanup: {}", error.report());
        }
        Ok(())
    }

    async fn lead(&self) {
        let (authority, identity) = (
            self.connection.authority.clone(),
            Arc::clone(&self.connection.identity),
        );
        match self
            .connection
            .operations
            .run(move || take_leadership(&authority, &identity))
            .await
        {
            Ok(epoch) => {
                self.epoch.store(epoch.get(), Ordering::Release);
                self.leading.store(true, Ordering::Release);
            }
            Err(error) if error.leader().is_some() => {}
            Err(error) => diagnostic::error!("controller leadership: {}", error.report()),
        }
    }

    fn serve_peer(&self, clients: &mut JoinSet<()>, incoming: Incoming) {
        if !incoming.management {
            return;
        }

        let protocol = match incoming.protocol.as_str() {
            capsid_cluster_protocol::CONTROL_PROTOCOL => capsid_cluster_protocol::CONTROL_PROTOCOL,
            capsid_cluster_protocol::BULK_PROTOCOL => capsid_cluster_protocol::BULK_PROTOCOL,
            _ => return,
        };
        let peer = Some((control::Peer::new(incoming.peer), protocol));
        self.serve(clients, incoming.stream, peer);
    }

    // Other hosts reach the cluster and the worker on this host at one address.
    fn serve_tcp(&self, clients: &mut JoinSet<()>, stream: TcpStream) {
        let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
            return;
        };
        let connection = self.connection();
        let (acceptor, ingress) = (self.acceptor.clone(), Arc::clone(&self.ingress));
        clients.spawn(async move {
            let Ok(Ok(hello)) = with_deadline(
                forwarding::CONNECT_TIMEOUT,
                "TLS hello",
                hello::read(stream),
            )
            .await
            else {
                return;
            };
            if !WORKER_PROTOCOLS
                .iter()
                .any(|protocol| hello.offers(protocol))
            {
                return client(hello.stream, acceptor, connection, permit).await;
            }

            drop(permit);
            if let Ok(_permit) = ingress.try_acquire_owned() {
                let _ = pass_to_worker(&connection.root, hello.stream).await;
            }
        });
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
        let mut connection = self.connection();
        if let Some((peer, protocol)) = peer {
            connection.transport_peer = Some(peer);
            connection.transport_protocol = Some(protocol);
        }

        clients.spawn(client(stream, self.acceptor.clone(), connection, permit));
    }

    fn connection(&self) -> Connection {
        let mut connection = self.connection.clone();
        connection.leading = self.leading.load(Ordering::Acquire);
        connection.leader = self.leadership.leader_address();
        connection.epoch =
            NonZeroU64::new(self.epoch.load(Ordering::Acquire)).unwrap_or(NonZeroU64::MIN);
        connection
    }
}

// The worker ends the TLS session with its own certificate, so the controller
// only moves bytes.
async fn pass_to_worker<T: Stream>(root: &StateRoot, mut stream: T) -> Result<()> {
    let mut worker = UnixStream::connect(root.ingress_socket()).await?;
    Ok(net::relay(&mut stream, &mut worker).await?)
}

async fn client<T: Stream + 'static>(
    stream: T,
    acceptor: TlsAcceptor,
    connection: Connection,
    _permit: OwnedSemaphorePermit,
) {
    let _ = control::serve(stream, acceptor, connection).await;
}

// The worker on this host reaches its controller here, with the same
// certificates as over the network.
fn bind_local(root: &StateRoot) -> Result<UnixListener> {
    let path = root.cluster().socket();
    fs::remove_file(&path).ignore_not_found()?;
    Ok(UnixListener::bind(path)?)
}

async fn accept_tcp(listener: Option<&TcpListener>) -> io::Result<(TcpStream, SocketAddr)> {
    match listener {
        Some(listener) => listener.accept().await,
        None => future::pending().await,
    }
}

pub(crate) async fn serve_connection<T: Stream + 'static>(
    stream: T,
    acceptor: TlsAcceptor,
    connection: Connection,
) -> Result<bool> {
    let stream = acceptor.accept(stream).await?;
    let leaf = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|values| values.first());
    let peer = leaf.map(|value| PeerDigest::of(value));
    let mut connection = connection;
    connection.certificate = leaf.map(|value| Arc::new(value.to_vec()));
    // Only controllers reuse a connection, for their Raft and artifact
    // traffic; an idle one closes when no request header arrives in time.
    let controller =
        leaf.is_some_and(|value| controllers::authorize(&connection.identity, value).is_ok());
    let upgraded = Arc::new(AtomicBool::new(false));
    let switched = Arc::clone(&upgraded);
    http1::Builder::new()
        .keep_alive(controller)
        .timer(TokioTimer::new())
        .header_read_timeout(CONTROLLER_IDLE)
        .serve_connection(
            TokioIo::new(stream),
            service_fn(move |request| {
                let peer = peer.clone();
                let connection = connection.clone();
                let switched = Arc::clone(&switched);
                async move {
                    let response = handle(request, peer, connection).await;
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
