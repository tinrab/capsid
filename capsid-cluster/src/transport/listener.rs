use std::{
    collections::HashMap,
    convert::Infallible,
    fs, future,
    num::NonZeroU64,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use capsid_attachment::Broker;
use capsid_authority::{Authority, ReplicatedConnection};
use capsid_client::Stream;
use capsid_cluster_protocol::{HTTP2, HttpError, REQUEST_TIMEOUT, WorkerProtocol};
use capsid_cluster_registry::Registry;
use capsid_controller::ExecutionHandle;
use capsid_core::{
    ErrorReport, IgnoreNotFound,
    diagnostic::{self, Level, Repeated},
    sync,
};
use capsid_error::{Error, Result};
use capsid_host::{
    ServiceTask, StateRoot,
    net::{self, Acceptor},
    secret::Keyring,
    with_deadline,
};
use capsid_identity::{ControlTransport, Identity, Info, PeerDigest, Signatory};
use capsid_membership::p2p::{self, Network, PeerTraffic};
use capsid_model::{cluster::Role, time::UnixMillis};
use capsid_network::protection;
use capsid_protocol::forwarding;
use http_body_util::Full;
use hyper::{
    body::{self, Bytes},
    http::{Request, Response, StatusCode},
    server::conn::{http1, http2},
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use tokio::{
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time,
};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

use crate::{
    controllers::{self, artifacts, certificate},
    project_api::Slot,
    transport::{
        Connection, Lead, Operations, control, hello,
        routes::{failure, handle},
    },
};

// Connections of nodes and of other controllers.
const MAX_CLIENTS: usize = 4096;

// Connections over that limit, which are only told so.
const MAX_REFUSED: usize = 64;

// A node has one connection for control and one for bulk traffic, more for a
// moment while it replaces one, and one for each stream it opens.
const MAX_CLIENTS_PER_NODE: usize = 512;

const MAX_REQUESTS_PER_CLIENT: u32 = 128;

// A node that is gone without closing its connection is noticed by these.
const PING_INTERVAL: Duration = Duration::from_secs(5);

const PING_TIMEOUT: Duration = Duration::from_secs(10);

// Connections of other hosts to the worker on this one.
const MAX_INGRESS: usize = 1024;

const LEADERSHIP_RETRY_DELAY: Duration = Duration::from_millis(250);

const REVOCATION_INTERVAL: Duration = Duration::from_secs(2);

const CONTROLLER_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) struct Listener {
    artifacts: ServiceTask<Error>,

    certificate: ServiceTask<Error>,

    revocations: ServiceTask<Error>,

    unsealing: ServiceTask<Error>,

    task: ServiceTask<Error>,
}

struct Accepting {
    connection: Connection,

    acceptor: TlsAcceptor,

    permits: Arc<Semaphore>,

    refused: Arc<Semaphore>,

    ingress: Arc<Semaphore>,
}

const HTTP1: &[u8] = b"http/1.1";

// Why a connection gets no service.
const FULL: &str = "this controller serves as many connections as it can; retry later";

const NODE_FULL: &str = "this node has too many connections to its controller; retry later";

// What a listener shares with the service that starts it, and with the
// listeners that replace it.
pub(crate) struct Shared {
    pub(crate) authority: Authority,

    pub(crate) operations: Operations,

    pub(crate) execution: Arc<OnceLock<ExecutionHandle>>,

    pub(crate) api: Slot,

    pub(crate) attachments: Arc<Broker>,

    pub(crate) keyring: Keyring,

    pub(crate) controllers: Arc<controllers::ControllerConnections>,
}

impl Listener {
    pub(crate) async fn start(
        root: StateRoot,
        identity: Arc<Identity>,
        shared: Shared,
    ) -> Result<Self> {
        let Shared {
            authority,
            operations,
            execution,
            api,
            attachments,
            keyring,
            controllers: connections,
        } = shared;
        if let Some(expected) = identity.info.libp2p
            && capsid_p2p::Identity::load(&root.peer())?.peer_id() != expected
        {
            return Err(Error::conflict(
                "controller peer key differs from its retained cluster identity",
            ));
        }

        protection::publish(&root, [], None)?;
        let network = Network::start(&root, &identity.info, PeerTraffic::Control)?;
        let acceptor = acceptor(&identity.info, authority.signatory())?;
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
            let connections = Arc::clone(&connections);
            ServiceTask::spawn("keyring unsealing", move |_| async move {
                controllers::keyring::run(root, authority, connections, keyring).await;
                Ok(())
            })
        };
        let certificate = {
            let (root, authority) = (root.as_ref().clone(), authority.clone());
            let (identity, operations) = (Arc::clone(&identity), operations.clone());
            ServiceTask::spawn("controller certificate", move |_| async move {
                certificate::maintain(root, authority, identity, operations).await;
                Ok(())
            })
        };
        let revocations = {
            let (authority, identity) = (authority.clone(), Arc::clone(&identity));
            let (operations, attachments) = (operations.clone(), Arc::clone(&attachments));
            ServiceTask::spawn("attachment revocation", move |_| async move {
                end_revoked(authority, identity, operations, attachments).await
            })
        };
        let lead = Lead {
            leading: AtomicBool::new(leadership.is_leader()),
            epoch: AtomicU64::new(epoch.get()),
            leadership,
        };
        let accepting = Accepting {
            connection: Connection {
                lead: Arc::new(lead),
                uploads: Arc::default(),
                clients: Arc::default(),
                refusal: None,
                root,
                authority,
                identity,
                operations,
                epoch,
                execution,
                api,
                attachments,
                keyring,
                transport_peer: None,
                transport_protocol: None,
                certificate: None,
                taken_in: Arc::default(),
                leading: false,
                leader: None,
            },
            acceptor,
            permits: Arc::new(Semaphore::new(MAX_CLIENTS)),
            refused: Arc::new(Semaphore::new(MAX_REFUSED)),
            ingress: Arc::new(Semaphore::new(MAX_INGRESS)),
        };
        let task = ServiceTask::spawn("cluster listener", move |stop| {
            accepting.run(local, tcp, network, stop)
        });
        Ok(Self {
            artifacts,
            certificate,
            revocations,
            unsealing,
            task,
        })
    }

    pub(crate) async fn shutdown(self) {
        if let Err(error) = self.task.shutdown().await {
            diagnostic::error!("cluster listener shutdown: {}", error.report());
        }

        drop(self.artifacts);
        drop(self.certificate);
        drop(self.revocations);
        drop(self.unsealing);
    }
}

// The leader ends the attachments of a node when it revokes it. The other
// controllers, which keep those that clients opened through them, read it from
// their copy of the registry.
async fn end_revoked(
    authority: Authority,
    identity: Arc<Identity>,
    operations: Operations,
    attachments: Arc<Broker>,
) -> Result<()> {
    let mut failure = Repeated::at(Level::Warning);
    loop {
        let (authority, identity) = (authority.clone(), Arc::clone(&identity));
        let listed = operations
            .run(move || Registry::open(&authority, identity)?.list_revoked(UnixMillis::now()))
            .await;
        for revoked in listed.iter().flatten() {
            if revoked.role == Role::Worker {
                attachments.revoke_node(revoked.node);
            }
        }

        failure.update(
            "revoked nodes",
            listed.err().map(|error| error.report().to_string()),
        );
        time::sleep(REVOCATION_INTERVAL).await;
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

    // The new epoch ends every worker's session, so requests wait for workers
    // to return from before that.
    registry.connection.commits().lead();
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
        let mut local = Acceptor::new(local, "cluster socket");
        let mut tcp = tcp.map(|tcp| Acceptor::new(tcp, "cluster listener"));
        let lead = Arc::clone(&self.connection.lead);
        let mut changes = lead.leadership.changes();
        let mut wanted = *changes.borrow_and_update();
        loop {
            let leading = lead.leading();
            tokio::select! {
                () = stop.cancelled() => break,
                changed = changes.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    wanted = *changes.borrow_and_update();
                    if !wanted {
                        lead.leading.store(false, Ordering::Release);
                    }
                }
                // A new leader fences the previous leader's worker sessions;
                // a failed attempt is retried while this controller leads.
                () = time::sleep(LEADERSHIP_RETRY_DELAY), if wanted && !leading => {
                    self.lead().await;
                }
                stream = local.next() => self.serve(&mut clients, stream, None),
                stream = accept_tcp(&mut tcp) => self.serve_tcp(&mut clients, stream),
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
                let lead = &self.connection.lead;
                lead.epoch.store(epoch.get(), Ordering::Release);
                lead.leading.store(true, Ordering::Release);
            }
            Err(error) if error.leader().is_some() => {}
            Err(error) => diagnostic::error!("controller leadership: {}", error.report()),
        }
    }

    fn serve_peer(&self, clients: &mut JoinSet<()>, incoming: capsid_p2p::Incoming) {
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
        let Some((connection, permit)) = self.admit() else {
            return;
        };
        let (acceptor, ingress) = (self.acceptor.clone(), Arc::clone(&self.ingress));
        clients.spawn(async move {
            // It fails only for a client that is gone.
            if net::configure_socket(&stream).is_err() {
                return;
            }

            let Ok(Ok(hello)) = with_deadline(
                forwarding::CONNECT_TIMEOUT,
                "TLS hello",
                hello::read(stream),
            )
            .await
            else {
                return;
            };
            if !WorkerProtocol::ALL
                .iter()
                .any(|protocol| hello.offers(protocol.alpn()))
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
        let Some((mut connection, permit)) = self.admit() else {
            return;
        };
        if let Some((peer, protocol)) = peer {
            connection.transport_peer = Some(peer);
            connection.transport_protocol = Some(protocol);
        }

        clients.spawn(client(stream, self.acceptor.clone(), connection, permit));
    }

    fn admit(&self) -> Option<(Connection, OwnedSemaphorePermit)> {
        let mut connection = self.connection.clone();
        if let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() {
            return Some((connection, permit));
        }

        connection.refusal = Some(FULL);
        let permit = Arc::clone(&self.refused).try_acquire_owned().ok()?;
        Some((connection, permit))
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

async fn accept_tcp(listener: &mut Option<Acceptor<TcpListener>>) -> TcpStream {
    match listener {
        Some(listener) => listener.next().await,
        None => future::pending().await,
    }
}

// Nodes share an HTTP/2 connection between their requests. Streams that take
// a connection over, and the controllers' Raft traffic, use HTTP/1.1.
pub(crate) fn acceptor(cluster: &Info, controller: Arc<Signatory>) -> Result<TlsAcceptor> {
    let mut config = capsid_identity::server(cluster, controller)?;
    config.alpn_protocols = vec![HTTP2.to_vec(), HTTP1.to_vec()];
    Ok(TlsAcceptor::from(Arc::new(config)))
}

// Counts the connections of one certificate while it lives.
struct NodeClient {
    clients: Arc<Mutex<HashMap<PeerDigest, usize>>>,

    peer: PeerDigest,
}

impl NodeClient {
    fn admit(connection: &Connection, peer: &PeerDigest) -> Option<Self> {
        let mut clients = sync::lock(&connection.clients);
        let count = clients.entry(peer.clone()).or_default();
        if *count >= MAX_CLIENTS_PER_NODE {
            return None;
        }

        *count += 1;
        Some(Self {
            clients: Arc::clone(&connection.clients),
            peer: peer.clone(),
        })
    }
}

impl Drop for NodeClient {
    fn drop(&mut self) {
        let mut clients = sync::lock(&self.clients);
        if let Some(count) = clients.get_mut(&self.peer) {
            *count -= 1;
            if *count == 0 {
                clients.remove(&self.peer);
            }
        }
    }
}

// Serves a connection until it closes, and answers whether a request took it
// over.
pub(crate) async fn serve_connection<T: Stream + 'static>(
    stream: T,
    acceptor: TlsAcceptor,
    mut connection: Connection,
) -> Result<bool> {
    let stream = with_deadline(REQUEST_TIMEOUT, "TLS handshake", acceptor.accept(stream)).await??;
    let session = stream.get_ref().1;
    let leaf = session
        .peer_certificates()
        .and_then(|values| values.first());
    let shared = session.alpn_protocol() == Some(HTTP2);
    let peer = leaf.map(|value| PeerDigest::of(value));
    connection.taken_in = Arc::default();
    connection.certificate = leaf.map(|value| Arc::new(value.to_vec()));
    // Only controllers reuse an HTTP/1.1 connection, for their Raft and
    // artifact traffic; an idle one closes when no request header arrives.
    let controller =
        leaf.is_some_and(|value| controllers::authorize(&connection.identity, value).is_ok());
    let client = match &peer {
        Some(peer) => {
            let client = NodeClient::admit(&connection, peer);
            if client.is_none() {
                connection.refusal = connection.refusal.or(Some(NODE_FULL));
            }
            client
        }
        None => None,
    };
    let upgraded = Arc::new(AtomicBool::new(false));
    let switched = Arc::clone(&upgraded);
    let service = service_fn(move |request| {
        let (peer, connection) = (peer.clone(), connection.current());
        let switched = Arc::clone(&switched);
        async move {
            let response = respond_within(request, peer, connection).await;
            if response.status() == StatusCode::SWITCHING_PROTOCOLS {
                switched.store(true, Ordering::Release);
            }
            Ok::<_, Infallible>(response)
        }
    });
    let stream = TokioIo::new(stream);
    if shared {
        http2::Builder::new(TokioExecutor::new())
            .timer(TokioTimer::new())
            .keep_alive_interval(PING_INTERVAL)
            .keep_alive_timeout(PING_TIMEOUT)
            .max_concurrent_streams(MAX_REQUESTS_PER_CLIENT)
            .adaptive_window(true)
            .serve_connection(stream, service)
            .await
            .map_err(HttpError::from)?;
    } else {
        http1::Builder::new()
            .keep_alive(controller)
            .timer(TokioTimer::new())
            .header_read_timeout(CONTROLLER_IDLE_TIMEOUT)
            .serve_connection(stream, service)
            .with_upgrades()
            .await
            .map_err(HttpError::from)?;
    }

    drop(client);
    Ok(upgraded.load(Ordering::Acquire))
}

async fn respond_within(
    request: Request<body::Incoming>,
    peer: Option<PeerDigest>,
    connection: Connection,
) -> Response<Full<Bytes>> {
    if let Some(reason) = connection.refusal {
        return failure(&Error::busy(reason));
    }

    with_deadline(
        REQUEST_TIMEOUT,
        "management request",
        handle(request, peer, connection),
    )
    .await
    .unwrap_or_else(|error| failure(&error.into()))
}
