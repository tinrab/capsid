// The one transport for requests between workers: long-lived connections, one
// per peer and protocol, carrying requests that each have an ID, answered in
// any order.
//
// A message on the wire is its request ID, a `u64`, and then its length and
// bytes as `net::write_message` writes them; an answer's bytes start with 0 and
// the reply, or with 1 and the failure as JSON. A p2p stream has a deadline and
// a byte budget for both directions (`capsid-p2p`'s `operation_timeout_ms` and
// `stream_bytes`), so a connection takes no new requests after
// `RENEW_INTERVAL` or once its requests and answers reach `MAX_BYTES`; the next
// request opens another while the old one finishes what it carries. A
// connection that fails fails every request on it, and the next request
// connects again.

use std::{
    collections::BTreeMap,
    future::Future,
    io::ErrorKind,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use capsid_attachment::Failure;
use capsid_client::Attachment;
use capsid_cluster_protocol::WorkerProtocol;
use capsid_core::{len_u64, sync::lock, units::MIB};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, net, with_deadline};
use capsid_model::NodeId;
use capsid_protocol::reason;
use tokio::{
    io::{self, AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, BufWriter},
    sync::{Semaphore, mpsc, oneshot},
    time::{self, Instant},
};

use crate::private_services;

// Requests one connection carries at once.
const IN_FLIGHT: usize = 64;

// How long a connection takes new requests.
const RENEW_INTERVAL: Duration = Duration::from_secs(240);

// How many bytes a connection carries before it takes no new requests. One
// larger message still travels, on a connection of its own.
const MAX_BYTES: u64 = 128 * MIB;

// How long a connection may sit with no request in flight before it closes.
const IDLE_TIMEOUT: Duration = Duration::from_mins(1);

pub(crate) type Connecting = Pin<Box<dyn Future<Output = Result<Attachment>> + Send>>;

pub(crate) type Connector = Arc<dyn Fn(NodeId) -> Connecting + Send + Sync>;

type Answer = oneshot::Sender<Result<Vec<u8>>>;

// Connects to the workers that this worker's routes name.
fn connector(root: StateRoot, protocol: WorkerProtocol) -> Connector {
    Arc::new(move |node| {
        let root = root.clone();
        Box::pin(async move { private_services::connect_peer(&root, node, protocol).await })
    })
}

#[derive(Clone)]
pub(crate) struct PeerConnections {
    connector: Connector,

    max_message: u64,

    connections: Arc<Mutex<BTreeMap<NodeId, Arc<Connection>>>>,
}

impl PeerConnections {
    pub(crate) fn new(root: StateRoot, protocol: WorkerProtocol, max_message: u64) -> Self {
        Self::over(connector(root, protocol), max_message)
    }

    fn over(connector: Connector, max_message: u64) -> Self {
        Self {
            connector,
            max_message,
            connections: Arc::default(),
        }
    }

    // Sends one message to `node` and answers with its reply, which has to
    // come within `timeout`.
    pub(crate) async fn call(
        &self,
        node: NodeId,
        message: Vec<u8>,
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        if len_u64(message.len()) > self.max_message {
            return Err(Error::invalid(format!(
                "a message to worker {node} holds more than {} bytes",
                self.max_message
            )));
        }

        with_deadline(timeout, &format!("request to worker {node}"), async {
            let connection = self.connection(node, len_u64(message.len())).await?;
            connection.call(message).await
        })
        .await?
    }

    async fn connection(&self, node: NodeId, bytes: u64) -> Result<Arc<Connection>> {
        if let Some(connection) = lock(&self.connections).get(&node)
            && connection.takes(bytes)
        {
            return Ok(Arc::clone(connection));
        }

        let stream = (self.connector)(node).await?;
        let connection = Arc::new(Connection::open(stream, self.max_message));
        let mut connections = lock(&self.connections);
        // Another request may have connected meanwhile; either works.
        if let Some(existing) = connections.get(&node)
            && existing.takes(bytes)
        {
            return Ok(Arc::clone(existing));
        }

        connections.insert(node, Arc::clone(&connection));
        Ok(connection)
    }
}

// What the tasks of a connection share with its requests.
struct Shared {
    // `None` once the connection closed, so no request can wait on it.
    pending: Mutex<Option<BTreeMap<u64, Answer>>>,

    bytes: AtomicU64,
}

impl Shared {
    fn carry(&self, message: &[u8]) {
        self.bytes
            .fetch_add(len_u64(message.len()), Ordering::AcqRel);
    }

    fn close(&self, error: &Error) {
        let pending = lock(&self.pending).take().unwrap_or_default();
        for answer in pending.into_values() {
            let _ = answer.send(Err(Error::busy(format!(
                "the connection failed: {}",
                reason::of(error)
            ))));
        }
    }

    // Closes a connection that nothing waits on.
    fn close_idle(&self) -> bool {
        let mut pending = lock(&self.pending);
        let idle = pending.as_ref().is_none_or(BTreeMap::is_empty);
        if idle {
            *pending = None;
        }
        idle
    }
}

// Forgets a request that was answered or abandoned.
struct Waiting<'a> {
    shared: &'a Shared,

    id: u64,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if let Some(pending) = lock(&self.shared.pending).as_mut() {
            pending.remove(&self.id);
        }
    }
}

pub(crate) struct Connection {
    outgoing: mpsc::Sender<(u64, Vec<u8>)>,

    shared: Arc<Shared>,

    permits: Semaphore,

    opened: Instant,

    next: AtomicU64,
}

impl Connection {
    // Connects to `node` for requests that have to share one connection.
    pub(crate) async fn connect(
        root: &StateRoot,
        node: NodeId,
        protocol: WorkerProtocol,
        max_message: u64,
    ) -> Result<Self> {
        let stream = private_services::connect_peer(root, node, protocol).await?;
        Ok(Self::open(stream, max_message))
    }

    // Starts the tasks that write the connection's requests and read its
    // answers.
    fn open(stream: Attachment, max_message: u64) -> Self {
        let (reader, writer) = io::split(stream);
        let (outgoing, queued) = mpsc::channel(IN_FLIGHT);
        let shared = Arc::new(Shared {
            pending: Mutex::new(Some(BTreeMap::new())),
            bytes: AtomicU64::new(0),
        });
        tokio::spawn(write_requests(writer, queued, Arc::clone(&shared)));
        tokio::spawn(read_answers(reader, max_message, Arc::clone(&shared)));
        Self {
            outgoing,
            shared,
            permits: Semaphore::new(IN_FLIGHT),
            opened: Instant::now(),
            next: AtomicU64::new(1),
        }
    }

    pub(crate) fn closed(&self) -> bool {
        lock(&self.shared.pending).is_none()
    }

    fn takes(&self, bytes: u64) -> bool {
        let carried = self.shared.bytes.load(Ordering::Acquire);
        !self.closed()
            && self.opened.elapsed() < RENEW_INTERVAL
            && (carried == 0 || carried.saturating_add(bytes) <= MAX_BYTES)
    }

    pub(crate) async fn call(&self, message: Vec<u8>) -> Result<Vec<u8>> {
        let closed = || Error::busy("the connection to another worker closed");
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|error| closed().with_source(error))?;
        let id = self.next.fetch_add(1, Ordering::AcqRel);
        let (answer, reply) = oneshot::channel();
        lock(&self.shared.pending)
            .as_mut()
            .ok_or_else(closed)?
            .insert(id, answer);
        let _waiting = Waiting {
            shared: &self.shared,
            id,
        };
        self.shared.carry(&message);
        if self.outgoing.send((id, message)).await.is_err() {
            return Err(closed());
        }
        reply.await.map_err(|error| closed().with_source(error))?
    }
}

async fn write_requests(
    writer: impl AsyncWrite + Unpin,
    mut queued: mpsc::Receiver<(u64, Vec<u8>)>,
    shared: Arc<Shared>,
) {
    let mut writer = BufWriter::new(writer);
    loop {
        match time::timeout(IDLE_TIMEOUT, queued.recv()).await {
            Ok(Some((id, message))) => {
                if let Err(error) = write(&mut writer, id, &message).await {
                    return shared.close(&error);
                }
            }
            Ok(None) => break,
            Err(_) if shared.close_idle() => break,
            Err(_) => {}
        }
    }

    shared.close(&Error::busy("nothing uses the connection"));
    let _ = writer.shutdown().await;
}

async fn read_answers(mut reader: impl AsyncRead + Unpin, max_message: u64, shared: Arc<Shared>) {
    loop {
        // An answer has its status before the reply.
        match read(&mut reader, max_message + 1).await {
            Ok(Some((id, message))) => {
                shared.carry(&message);
                let answer = lock(&shared.pending)
                    .as_mut()
                    .and_then(|pending| pending.remove(&id));
                if let Some(answer) = answer {
                    let _ = answer.send(answered(&message));
                }
            }
            Ok(None) => return shared.close(&Error::busy("the other worker closed it")),
            Err(error) => return shared.close(&error),
        }
    }
}

async fn write(writer: &mut (impl AsyncWrite + Unpin), id: u64, message: &[u8]) -> Result<()> {
    writer.write_u64(id).await?;
    Ok(net::write_message(writer, message).await?)
}

// `None` once the other side closed the connection between two messages.
async fn read(
    reader: &mut (impl AsyncRead + Unpin),
    max_message: u64,
) -> Result<Option<(u64, Vec<u8>)>> {
    match reader.read_u64().await {
        Ok(id) => Ok(Some((id, net::read_message(reader, max_message).await?))),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(None),
        Err(error) => Err(error.into()),
    }
}

// Serves the requests on one connection from another worker: each runs in
// a task of its own, at most `IN_FLIGHT` at once, and its answer goes back
// with its ID when it is ready.
pub(crate) async fn serve<S, H, F>(stream: S, max_message: u64, handler: H) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    H: Fn(Vec<u8>) -> F + Send + 'static,
    F: Future<Output = Result<Vec<u8>>> + Send + 'static,
{
    let (mut reader, writer) = io::split(stream);
    let (answers, mut ready) = mpsc::channel::<(u64, Vec<u8>)>(IN_FLIGHT);
    let writing = tokio::spawn(async move {
        let mut writer = BufWriter::new(writer);
        while let Some((id, message)) = ready.recv().await {
            write(&mut writer, id, &message).await?;
        }

        let _ = writer.shutdown().await;
        Ok::<(), Error>(())
    });

    let permits = Arc::new(Semaphore::new(IN_FLIGHT));
    let result = loop {
        let (id, message) = match read(&mut reader, max_message).await {
            Ok(Some(message)) => message,
            Ok(None) => break Ok(()),
            Err(error) => break Err(error),
        };
        let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
            break Ok(());
        };
        let answers = answers.clone();
        let handled = handler(message);
        tokio::spawn(async move {
            let _permit = permit;
            // Only a failure that doesn't serialize goes unanswered; its
            // request then ends at its deadline.
            if let Ok(encoded) = answer(handled.await) {
                let _ = answers.send((id, encoded)).await;
            }
        });
    };
    drop(answers);
    let written = writing.await?;
    result.and(written)
}

fn answer(reply: Result<Vec<u8>>) -> Result<Vec<u8>> {
    let (status, bytes) = match reply {
        Ok(reply) => (0, reply),
        Err(error) => (1, serde_json::to_vec(&Failure::of(&error))?),
    };
    let mut encoded = Vec::with_capacity(bytes.len() + 1);
    encoded.push(status);
    encoded.extend(bytes);
    Ok(encoded)
}

fn answered(message: &[u8]) -> Result<Vec<u8>> {
    match message.split_first() {
        Some((0, reply)) => Ok(reply.to_vec()),
        Some((1, failure)) => Err(serde_json::from_slice::<Failure>(failure)?.error()),
        _ => Err(Error::invalid("a peer answer starts with its status")),
    }
}

#[cfg(test)]
mod tests;
