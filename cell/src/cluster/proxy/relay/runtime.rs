use super::{Poll, Snapshot};
use crate::versions;
use crate::{
    cluster::{Role, now, outbound, pki, private_read, transport, worker},
    domain::{AgentTag, NodeId, ProcessIdentity},
    host,
    store::WorkerJournal,
};
use axum::http::Method;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    num::NonZeroU64,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll as TaskPoll},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
};

/// Operator-selected attachment ingress. Peer mode opens no proxy TCP listener.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Connectivity {
    /// Bind and advertise an explicit TCP listener.
    Tcp {
        /// Local bind address.
        listen: SocketAddr,
        /// Address returned to authorized attachment clients.
        advertise: SocketAddr,
    },
    /// Receive data through this proxy's enrolled peer runtime.
    Libp2p,
}

/// Public local attachment relay process state. It contains no attachment keys.
#[derive(Serialize, Deserialize)]
pub struct Status {
    /// Enrolled proxy identity.
    pub node: NodeId,
    /// Durable relay process incarnation.
    pub agent: AgentTag,
    /// Kernel boot owning the process.
    pub host_boot_id: String,
    /// Actual relay process identity.
    pub process: ProcessIdentity,
    /// Advertised client data address.
    pub destination: crate::node::Destination,
    /// Most recently accepted controller incarnation.
    pub controller_epoch: u64,
    /// Whether a recent control poll succeeded.
    pub connected: bool,
    /// Number of eligible worker destinations.
    pub workers: usize,
    /// Number of admitted encrypted streams.
    pub connections: usize,
    /// Encrypted bytes forwarded from completed client connections.
    pub bytes_from_clients: u64,
    /// Encrypted bytes forwarded from workers on completed connections.
    pub bytes_from_workers: u64,
    /// Last bounded control diagnostic.
    pub error: Option<String>,
}

/// Inspect this host's retained relay status and actual process liveness.
pub fn status(root: &Path) -> io::Result<Status> {
    let member = worker::load_membership_as(root, Role::Proxy)?;
    let mut value: Status = private_read(&root.join("relay-status.json"))?;
    if value.node != member.certificate.member.node {
        return Err(io::Error::other("relay status belongs to another node"));
    }
    if value.host_boot_id != host::boot_id()? || !host::process_is_live(&value.process)? {
        value.connected = false;
        value.connections = 0;
        value.error = Some("relay process is not running".into());
    }
    Ok(value)
}

struct Recording<T> {
    stream: T,
    bytes: Vec<u8>,
    recording: bool,
}
impl<T: AsyncRead + Unpin> AsyncRead for Recording<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> TaskPoll<io::Result<()>> {
        let before = buffer.filled().len();
        let result = Pin::new(&mut self.stream).poll_read(cx, buffer);
        if self.recording && matches!(result, TaskPoll::Ready(Ok(()))) {
            let bytes = &buffer.filled()[before..];
            if self.bytes.len().saturating_add(bytes.len()) > 64 * 1024 {
                return TaskPoll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "relay TLS hello exceeds 64 KiB",
                )));
            }
            self.bytes.extend_from_slice(bytes);
        }
        result
    }
}
impl<T: AsyncWrite + Unpin> AsyncWrite for Recording<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> TaskPoll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> TaskPoll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> TaskPoll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}
type Routes = Arc<RwLock<Option<(Instant, BTreeMap<NodeId, crate::node::Ingress>)>>>;

#[derive(Clone)]
struct RelayContext {
    root: PathBuf,
    relay: NodeId,
    agent: AgentTag,
    destination: crate::node::Destination,
    pool: Arc<outbound::Pool>,
    routes: Routes,
    traffic: Arc<(AtomicU64, AtomicU64)>,
}
struct Count(Arc<AtomicUsize>);
impl Drop for Count {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn forward<T: crate::client::Stream + 'static>(
    socket: T,
    context: RelayContext,
) -> io::Result<()> {
    let mut hello = tokio::time::timeout(
        Duration::from_secs(5),
        tokio_rustls::LazyConfigAcceptor::new(
            rustls::server::Acceptor::default(),
            Recording {
                stream: socket,
                bytes: Vec::new(),
                recording: true,
            },
        ),
    )
    .await
    .map_err(io::Error::other)??;
    let registration = {
        let client = hello.client_hello();
        let protocols = client
            .alpn()
            .map(|protocols| protocols.collect::<Vec<_>>())
            .unwrap_or_default();
        if protocols.as_slice() == [outbound::ALPN] {
            if client.server_name() != Some(pki::proxy_name(context.relay).as_str()) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "outbound relay identity mismatch",
                ));
            }
            true
        } else if matches!(protocols.as_slice(), [only] if *only == crate::cluster::attachments::direct::ALPN
            || *only == crate::cluster::private_services::ALPN || *only == crate::cluster::ingress::ALPN)
        {
            false
        } else {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "relay requires an authorized worker protocol",
            ));
        }
    };
    if registration {
        let crate::node::Destination::Tcp { endpoint } = context.destination else {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "peer proxy does not accept TCP outbound registrations",
            ));
        };
        hello.io.recording = false;
        hello.io.bytes = Vec::new();
        let member = worker::load_membership_as(&context.root, Role::Proxy)?;
        let config = pki::node_server(
            &member.cluster,
            &member.certificate.certificate,
            &member.key,
            vec![outbound::ALPN.to_vec()],
        )?;
        let socket =
            tokio::time::timeout(Duration::from_secs(3), hello.into_stream(Arc::new(config)))
                .await
                .map_err(io::Error::other)??;
        return outbound::accept(&context.root, context.agent, endpoint, socket, context.pool)
            .await;
    }
    let (node, path) = {
        let client = hello.client_hello();
        let name = client
            .server_name()
            .ok_or_else(|| io::Error::other("relay requires worker SNI"))?;
        let routes = context
            .routes
            .read()
            .map_err(|_| io::Error::other("relay routes unavailable"))?;
        let (deadline, routes) = routes
            .as_ref()
            .ok_or_else(|| io::Error::other("relay is not authorized"))?;
        if Instant::now() >= *deadline {
            return Err(io::Error::other("relay control lease expired"));
        }
        routes
            .iter()
            .find_map(|(node, path)| (name == pki::worker_name(*node)).then_some((*node, *path)))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "SNI does not identify an authorized worker",
                )
            })?
    };
    let mut upstream: crate::client::Attachment = match path {
        crate::node::Ingress::Direct { endpoint, .. } => Box::new(
            tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(endpoint))
                .await
                .map_err(io::Error::other)??,
        ),
        crate::node::Ingress::Libp2p {
            connected: true, ..
        } => tokio::time::timeout(
            Duration::from_secs(3),
            crate::cluster::p2p::connect_data(&context.root, path),
        )
        .await
        .map_err(io::Error::other)??,
        crate::node::Ingress::Outbound {
            relay,
            endpoint,
            connected: true,
            ..
        } if relay == context.relay
            && context.destination == (crate::node::Destination::Tcp { endpoint }) =>
        {
            Box::new(context.pool.connection(node)?.open().await?)
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "worker has no active path through this relay",
            ));
        }
    };
    upstream.write_all(&hello.io.bytes).await?;
    // The private peer tunnel buffers frames; the worker needs this hello
    // before the client's next read can make progress.
    upstream.flush().await?;
    let prefix = hello.io.bytes.len() as u64;
    let mut socket = hello.io.stream;
    let (sent, received) = tokio::time::timeout(
        Duration::from_secs(24 * 3600),
        tokio::io::copy_bidirectional_with_sizes(&mut socket, &mut upstream, 8192, 8192),
    )
    .await
    .map_err(io::Error::other)??;
    context
        .traffic
        .0
        .fetch_add(sent + prefix, Ordering::Relaxed);
    context.traffic.1.fetch_add(received, Ordering::Relaxed);
    Ok(())
}

/// Serve encrypted attachment traffic without KVM, guest images, or guest credentials.
/// A fresh controller lease is required before accepting each new client.
pub async fn serve(root: &Path, connectivity: Connectivity) -> io::Result<()> {
    if let Connectivity::Tcp { listen, advertise } = connectivity {
        if listen.port() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "relay requires a nonzero listener",
            ));
        }
        crate::node::Destination::Tcp {
            endpoint: advertise,
        }
        .validate()?;
    }
    let _lock = worker::lock(root)?;
    let mut member = worker::load_membership_as(root, Role::Proxy)?;
    if root.join("recovery.pending.json").try_exists()?
        || root.join("proxy-definition.json").try_exists()?
    {
        return Err(io::Error::other(
            "finish pending recovery and use a separate identity from service proxy state",
        ));
    }
    let definition = root.join("relay-definition.json");
    if definition.exists() {
        let old: Connectivity = private_read(&definition)?;
        if old != connectivity {
            return Err(io::Error::other(
                "relay bindings are immutable; enroll another identity",
            ));
        }
    } else {
        host::atomic_json(&definition, &connectivity)?;
    }
    let mut network = match connectivity {
        Connectivity::Libp2p => crate::cluster::p2p::Network::start_data(root, &member.cluster)?,
        Connectivity::Tcp { .. } => crate::cluster::p2p::Network::start(root, &member.cluster)?,
    };
    let data_limit = match connectivity {
        Connectivity::Libp2p => network
            .as_ref()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "peer proxy requires its enrolled runtime",
                )
            })?
            .require_data()?,
        Connectivity::Tcp { .. } => 0,
    };
    if crate::cluster::present(&root.join("renewal.pending.json"))? {
        worker::renew_as_locked(root, Role::Proxy).await?;
        member = worker::load_membership_as(root, Role::Proxy)?;
    }
    if network.is_some() {
        crate::cluster::peers::bind_locked(root, Role::Proxy).await?;
    }
    let destination = match connectivity {
        Connectivity::Tcp { advertise, .. } => crate::node::Destination::Tcp {
            endpoint: advertise,
        },
        Connectivity::Libp2p => crate::node::Destination::Libp2p {
            peer: network
                .as_ref()
                .ok_or_else(|| io::Error::other("missing proxy peer runtime"))?
                .peer_id()?,
        },
    };
    let mut journal = WorkerJournal::open(&root.join("worker.db")).map_err(io::Error::other)?;
    let (agent, mut epoch) = journal.begin_proxy().map_err(io::Error::other)?;
    let listener = match connectivity {
        Connectivity::Tcp { listen, .. } => Some(TcpListener::bind(listen).await?),
        Connectivity::Libp2p => None,
    };
    let routes: Routes = Arc::new(RwLock::new(None));
    let active = Arc::new(AtomicUsize::new(0));
    let traffic = Arc::new((AtomicU64::new(0), AtomicU64::new(0)));
    let permits = Arc::new(Semaphore::new(64));
    let forwarding = RelayContext {
        root: root.to_owned(),
        relay: member.certificate.member.node,
        agent,
        destination,
        pool: Arc::new(outbound::Pool::default()),
        routes: Arc::clone(&routes),
        traffic: Arc::clone(&traffic),
    };
    let mut connections = JoinSet::new();
    let mut status = Status {
        node: member.certificate.member.node,
        agent,
        host_boot_id: host::boot_id()?,
        process: host::process_identity(std::process::id())?,
        destination,
        controller_epoch: epoch,
        connected: false,
        workers: 0,
        connections: 0,
        bytes_from_clients: 0,
        bytes_from_workers: 0,
        error: None,
    };
    host::atomic_json(&root.join("relay-status.json"), &status)?;
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut sequence = NonZeroU64::MIN;
    let mut pending: Option<Poll> = None;
    let mut acknowledged = BTreeMap::new();
    let mut connection_errors = 0usize;
    let serving = async {
        loop {
            tokio::select! {
                Some(result)=connections.join_next(),if !connections.is_empty()=>{
                    report_connection(result, &mut connection_errors);
                },
                accepted=accept(&listener)=>{
                    let socket=accepted?;
                    while let Some(result) = connections.try_join_next() { report_connection(result, &mut connection_errors); }
                    outbound::configure_socket(&socket)?;
                    if let Ok(permit)=Arc::clone(&permits).try_acquire_owned() {
                        let context=forwarding.clone(); let count=Arc::clone(&active); count.fetch_add(1,Ordering::Relaxed);
                        connections.spawn(async move { let _permit=permit; let _count=Count(count); forward(socket,context).await });
                    }
                },
                incoming=crate::cluster::p2p::incoming(&mut network)=>{
                    let incoming=incoming.ok_or_else(||io::Error::other("proxy peer runtime stopped"))?;
                    while let Some(result) = connections.try_join_next() { report_connection(result, &mut connection_errors); }
                    if !incoming.management || incoming.protocol!=crate::cluster::peers::DATA_PROTOCOL || data_limit==0 || connections.len()>=data_limit {continue;}
                    if let Ok(permit)=Arc::clone(&permits).try_acquire_owned() {
                        let context=forwarding.clone();let count=Arc::clone(&active); count.fetch_add(1,Ordering::Relaxed);
                        let root=root.to_owned();
                        connections.spawn(async move {
                            let _permit=permit;let _count=Count(count);
                            crate::cluster::p2p::with_authority(&root,Role::Proxy,incoming.peer, |origin| async move { origin.controller()?; forward(incoming.stream,context).await }).await
                        });
                    }
                },
                _=tick.tick()=>{
                    if member.certificate.member.expires_at <= now()? + 3600 {
                        worker::renew_as_locked(root,Role::Proxy).await?;
                        member=worker::load_membership_as(root,Role::Proxy)?;
                    }
                    let request=pending.get_or_insert_with(||Poll {version:versions::CLUSTER,agent,sequence,last_controller_epoch:epoch,destination,workers:acknowledged.clone()});
                    let response=transport::request::<Snapshot>(&member.cluster,Some((&member.certificate.certificate,&member.key)),Method::POST,"/proxy/v1/relay",request).await;
                    match response {
                        Ok(snapshot)=>{
                            if snapshot.version!=versions::CLUSTER || snapshot.node!=status.node || snapshot.epoch.get()<epoch {
                                return Err(io::Error::other("relay response changed identity or moved backwards"));
                            }
                            for ingress in snapshot.workers.values() { ingress.validate()?; }
                            journal.accept_controller_epoch(snapshot.epoch).map_err(io::Error::other)?;
                            epoch=snapshot.epoch.get(); status.controller_epoch=epoch;
                            if snapshot.workers.len()>1024 {return Err(io::Error::other("attachment worker map exceeds capacity"));}
                            acknowledged=snapshot.workers.clone();
                            status.workers=snapshot.workers.len(); status.connected=true; status.error=None;
                            *routes.write().map_err(|_|io::Error::other("relay routes unavailable"))?=Some((Instant::now()+Duration::from_secs(3),snapshot.workers));
                            sequence=NonZeroU64::new(sequence.get().checked_add(1).ok_or_else(||io::Error::other("relay sequence exhausted"))?).ok_or_else(||io::Error::other("relay sequence exhausted"))?;
                            pending=None;
                        },
                        Err(error) if matches!(error.kind(),io::ErrorKind::PermissionDenied|io::ErrorKind::InvalidInput|io::ErrorKind::AlreadyExists)=>return Err(error),
                        Err(error)=>{status.connected=false;status.error=Some(error.to_string().chars().take(1024).collect());}
                    }
                    status.connections=active.load(Ordering::Relaxed);
                    status.bytes_from_clients=traffic.0.load(Ordering::Relaxed);
                    status.bytes_from_workers=traffic.1.load(Ordering::Relaxed);
                    host::atomic_json(&root.join("relay-status.json"),&status)?;
                }
            }
        }
    };
    // Signals must cancel an in-flight poll or renewal, including while the
    // relay path is unavailable. Retained request state owns any uncertain reply.
    let result = tokio::select! {
        _ = term.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
        result = serving => result,
    };
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    status.connected = false;
    status.connections = 0;
    if let Err(error) = &result {
        status.error = Some(error.to_string().chars().take(1024).collect());
    }
    host::atomic_json(&root.join("relay-status.json"), &status)?;
    crate::cluster::p2p::Network::finish(network, result).await
}

fn report_connection(result: Result<io::Result<()>, tokio::task::JoinError>, errors: &mut usize) {
    if let Err(error) = result.map_err(io::Error::other).and_then(|value| value) {
        if *errors < 16 {
            eprintln!(
                "relay connection: {}",
                error.to_string().chars().take(512).collect::<String>()
            );
        }
        *errors = errors.saturating_add(1);
    }
}

async fn accept(listener: &Option<TcpListener>) -> io::Result<TcpStream> {
    match listener {
        Some(listener) => listener.accept().await.map(|(socket, _)| socket),
        None => std::future::pending().await,
    }
}
