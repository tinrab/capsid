// The one transport for requests between workers: long-lived connections, one
// per peer and protocol, carrying requests that each have an ID, answered in
// any order.
//
// A message on the wire is its request ID, a `u64`, and then its length and
// bytes as `net::write_message` writes them; an answer's bytes start with 0 and
// the reply, or with 1 and the failure as JSON. An empty message takes back the
// request with its ID, for one that only looks, and an empty answer says that
// its handler was dropped. A p2p stream has a deadline and
// a byte budget for both directions (`capsid-p2p`'s `operation_timeout_ms` and
// `stream_bytes`), so a connection takes no new requests after
// `RENEW_INTERVAL` or once `MAX_BYTES` can't hold another; the next request
// opens another connection while the old one finishes what it carries. A
// request counts from the start with the longest answer that its caller
// expects, since answers that come later draw on the same budget. A
// connection that fails fails every request on it, and the next request
// connects again. Whether the other worker did one that was sent is unknown, so
// it fails as timed out, and one that wasn't as busy.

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
    task::AbortHandle,
    time::{self, Instant},
};

use crate::private_services;

// Requests one connection carries at once.
const IN_FLIGHT: usize = 64;

// How long a connection takes new requests.
const RENEW_INTERVAL: Duration = Duration::from_secs(240);

// How many bytes of requests and answers a connection carries: a p2p stream's
// 256 MiB, less what TLS and framing add. One that needs more still travels,
// on a connection of its own.
const MAX_BYTES: u64 = 240 * MIB;

// What a caller expects of an answer that carries no data, with room to spare.
pub(crate) const SHORT_ANSWER_BYTES: u64 = MIB;

// How long a connection may sit with no request in flight before it closes.
const IDLE_TIMEOUT: Duration = Duration::from_mins(1);

pub(crate) type Connecting = Pin<Box<dyn Future<Output = Result<Attachment>> + Send>>;

pub(crate) type Connector = Arc<dyn Fn(NodeId) -> Connecting + Send + Sync>;

// A request whose answer is outstanding, and the longest one it expects.
struct Pending {
    answer: oneshot::Sender<Result<Vec<u8>>>,

    expected: u64,
}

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
    // come within `timeout`. The reply takes about `expected` bytes at most.
    pub(crate) async fn call(
        &self,
        node: NodeId,
        message: Vec<u8>,
        expected: u64,
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        self.send(node, message, expected, timeout, false).await
    }

    // The same for a message that changes nothing and may wait long for its
    // reply: once the caller stops waiting, the other worker does too.
    pub(crate) async fn watch(
        &self,
        node: NodeId,
        message: Vec<u8>,
        expected: u64,
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        self.send(node, message, expected, timeout, true).await
    }

    async fn send(
        &self,
        node: NodeId,
        message: Vec<u8>,
        expected: u64,
        timeout: Duration,
        revocable: bool,
    ) -> Result<Vec<u8>> {
        if len_u64(message.len()) > self.max_message {
            return Err(Error::invalid(format!(
                "a message to worker {node} holds more than {} bytes",
                self.max_message
            )));
        }

        with_deadline(timeout, &format!("request to worker {node}"), async {
            let bytes = len_u64(message.len()).saturating_add(expected);
            let connection = self.connection(node, bytes).await?;
            connection.send(message, expected, revocable).await
        })
        .await?
    }

    // A connection to `node` on which `bytes` are reserved.
    async fn connection(&self, node: NodeId, bytes: u64) -> Result<Arc<Connection>> {
        if let Some(connection) = lock(&self.connections).get(&node)
            && connection.reserve(bytes)
        {
            return Ok(Arc::clone(connection));
        }

        let stream = (self.connector)(node).await?;
        let connection = Arc::new(Connection::open(stream, self.max_message));
        let mut connections = lock(&self.connections);
        // Another request may have connected meanwhile; either works.
        if let Some(existing) = connections.get(&node)
            && existing.reserve(bytes)
        {
            return Ok(Arc::clone(existing));
        }

        connection.reserve(bytes);
        connections.insert(node, Arc::clone(&connection));
        Ok(connection)
    }
}

// What the tasks of a connection share with its requests.
struct Shared {
    // `None` once the connection closed, so no request can wait on it.
    pending: Mutex<Option<BTreeMap<u64, Pending>>>,

    // What the connection carried, and what is reserved on it.
    bytes: AtomicU64,
}

impl Shared {
    // Counts the `actual` bytes of an answer in place of the expected ones.
    fn settle(&self, expected: u64, actual: u64) {
        if actual > expected {
            self.bytes.fetch_add(actual - expected, Ordering::AcqRel);
        } else {
            self.bytes.fetch_sub(expected - actual, Ordering::AcqRel);
        }
    }

    fn close(&self, error: &Error) {
        let pending = lock(&self.pending).take().unwrap_or_default();
        for waiting in pending.into_values() {
            let _ = waiting.answer.send(Err(Error::timed_out(format!(
                "the connection failed before the answer: {}",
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

// Forgets a request that was answered or abandoned. What an abandoned one
// reserved stays reserved, since its answer may still come. One that can be taken
// back stays until the other worker says that nothing comes.
struct Waiting<'a> {
    connection: &'a Connection,

    id: u64,

    revocable: bool,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut pending = lock(&self.connection.shared.pending);
        let Some(pending) = pending
            .as_mut()
            .filter(|pending| pending.contains_key(&self.id))
        else {
            return;
        };
        let revoked = self.revocable
            && self
                .connection
                .outgoing
                .try_send((self.id, Vec::new()))
                .is_ok();
        if !revoked {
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
        // Each request may also be taken back.
        let (outgoing, queued) = mpsc::channel(2 * IN_FLIGHT);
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

    // Reserves `bytes` for a request and its answer, if the connection still
    // takes them.
    pub(crate) fn reserve(&self, bytes: u64) -> bool {
        !self.closed()
            && self.opened.elapsed() < RENEW_INTERVAL
            && self
                .shared
                .bytes
                .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                    let next = held.saturating_add(bytes);
                    (held == 0 || next <= MAX_BYTES).then_some(next)
                })
                .is_ok()
    }

    // Sends a message for which `reserve` took its length and `expected`.
    pub(crate) async fn call(&self, message: Vec<u8>, expected: u64) -> Result<Vec<u8>> {
        self.send(message, expected, false).await
    }

    async fn send(&self, message: Vec<u8>, expected: u64, revocable: bool) -> Result<Vec<u8>> {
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
            .insert(id, Pending { answer, expected });
        let _waiting = Waiting {
            connection: self,
            id,
            revocable,
        };
        if self.outgoing.send((id, message)).await.is_err() {
            return Err(closed());
        }
        reply.await.map_err(|error| {
            Error::timed_out("the connection closed before the answer").with_source(error)
        })?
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
                let waiting = lock(&shared.pending)
                    .as_mut()
                    .and_then(|pending| pending.remove(&id));
                if let Some(Pending { answer, expected }) = waiting {
                    shared.settle(expected, len_u64(message.len()));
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
// with its ID when it is ready, or an empty one once it was taken back.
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
    let running: Arc<Mutex<BTreeMap<u64, AbortHandle>>> = Arc::default();
    let result = loop {
        let (id, message) = match read(&mut reader, max_message).await {
            Ok(Some(message)) => message,
            Ok(None) => break Ok(()),
            Err(error) => break Err(error),
        };
        if message.is_empty() {
            let taken_back = lock(&running).remove(&id);
            if let Some(handler) = taken_back {
                handler.abort();
                let _ = answers.send((id, Vec::new())).await;
            }

            continue;
        }

        let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
            break Ok(());
        };
        let answers = answers.clone();
        let handled = handler(message);
        let held = Arc::clone(&running);
        // Locked until it is there, so that a handler which ends at once finds
        // itself.
        let mut running = lock(&running);
        let task = tokio::spawn(async move {
            let _permit = permit;
            let encoded = answer(handled.await);
            if lock(&held).remove(&id).is_none() {
                return;
            }

            // Only a failure that doesn't serialize goes unanswered; its
            // request then ends at its deadline.
            if let Ok(encoded) = encoded {
                let _ = answers.send((id, encoded)).await;
            }
        });
        running.insert(id, task.abort_handle());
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
