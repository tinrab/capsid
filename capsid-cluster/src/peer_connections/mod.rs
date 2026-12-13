// Long-lived connections between workers: one per peer and ALPN, carrying
// requests that each have an ID, answered in any order.
//
// A message on the wire is its request ID and length as two big-endian
// `u64`s, then its bytes; an answer's bytes start with 0 and the reply, or
// with 1 and the failure as JSON. A p2p stream has a deadline and a byte budget
// for both directions (`capsid-p2p`'s `operation_timeout_ms` and
// `stream_bytes`), so a connection takes no new requests after `MAX_AGE` or
// once its requests and answers reach `MAX_BYTES`; the next request opens
// another while the old one finishes what it carries. A connection that fails
// fails every request on it, and the next request connects again.

use std::{
    collections::BTreeMap,
    future::Future,
    io::ErrorKind,
    mem,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use capsid_attachment::Failure;
use capsid_client::Stream;
use capsid_core::{len_u64, sync::lock, units::MIB};
use capsid_error::{Error, Result};
use capsid_model::NodeId;
use capsid_protocol::reason;
use tokio::{
    io::{self, AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _},
    sync::{Semaphore, mpsc, oneshot},
    time::{self, Instant},
};

// Requests one connection carries at once.
const IN_FLIGHT: usize = 64;

// How long a connection takes new requests.
const MAX_AGE: Duration = Duration::from_secs(240);

// How many bytes a connection carries before it takes no new requests.
const MAX_BYTES: u64 = 128 * MIB;

// How long a connection may sit with no request in flight before it closes.
const IDLE_CLOSE: Duration = Duration::from_secs(60);

pub(crate) type Connecting = Pin<Box<dyn Future<Output = Result<Box<dyn Stream>>> + Send>>;

pub(crate) type Connector = Arc<dyn Fn(NodeId) -> Connecting + Send + Sync>;

type Answer = oneshot::Sender<Result<Vec<u8>>>;

struct Connection {
    outgoing: mpsc::Sender<(u64, Vec<u8>)>,

    pending: Arc<Mutex<BTreeMap<u64, Answer>>>,

    permits: Arc<Semaphore>,

    born: Instant,

    bytes: Arc<AtomicU64>,

    closed: Arc<AtomicBool>,

    next: AtomicU64,
}

impl Connection {
    fn usable(&self) -> bool {
        !self.closed.load(Ordering::Acquire)
            && self.born.elapsed() < MAX_AGE
            && self.bytes.load(Ordering::Acquire) < MAX_BYTES
    }
}

#[derive(Clone)]
pub(crate) struct PeerConnections {
    connector: Connector,

    max_message: u64,

    connections: Arc<Mutex<BTreeMap<NodeId, Arc<Connection>>>>,
}

impl PeerConnections {
    pub(crate) fn new(connector: Connector, max_message: u64) -> Self {
        Self {
            connector,
            max_message,
            connections: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    // Sends one message to `node` and answers with its reply.
    pub(crate) async fn request(&self, node: NodeId, message: Vec<u8>) -> Result<Vec<u8>> {
        if len_u64(message.len()) > self.max_message {
            return Err(Error::invalid(format!(
                "a message to worker {node} holds more than {} bytes",
                self.max_message
            )));
        }

        let connection = self.connection(node).await?;
        // no-slop-allow: no-discarded-error -- a semaphore's error says only that it closed, which the message states
        let _permit = Arc::clone(&connection.permits)
            .acquire_owned()
            .await
            .map_err(|_| Error::busy(format!("the connection to worker {node} closed")))?;
        let id = connection.next.fetch_add(1, Ordering::AcqRel);
        let (answer, reply) = oneshot::channel();
        lock(&connection.pending).insert(id, answer);
        // A connection that failed meanwhile has already failed what was
        // pending, and nothing would answer this request.
        if connection.closed.load(Ordering::Acquire) {
            lock(&connection.pending).remove(&id);
            return Err(Error::busy(format!(
                "the connection to worker {node} closed"
            )));
        }

        connection
            .bytes
            .fetch_add(len_u64(message.len()), Ordering::AcqRel);
        if connection.outgoing.send((id, message)).await.is_err() {
            lock(&connection.pending).remove(&id);
            return Err(Error::busy(format!(
                "the connection to worker {node} closed"
            )));
        }
        match reply.await {
            Ok(reply) => reply,
            Err(_) => Err(Error::busy(format!(
                "the connection to worker {node} closed before it answered"
            ))),
        }
    }

    async fn connection(&self, node: NodeId) -> Result<Arc<Connection>> {
        if let Some(connection) = lock(&self.connections).get(&node)
            && connection.usable()
        {
            return Ok(Arc::clone(connection));
        }

        let stream = (self.connector)(node).await?;
        let connection = Arc::new(open(stream, self.max_message));
        let mut connections = lock(&self.connections);
        // Another request may have connected meanwhile; either works.
        if let Some(existing) = connections.get(&node)
            && existing.usable()
        {
            return Ok(Arc::clone(existing));
        }

        connections.insert(node, Arc::clone(&connection));
        Ok(connection)
    }
}

// Starts the tasks that write a connection's requests and read its answers.
fn open(stream: Box<dyn Stream>, max_message: u64) -> Connection {
    let (reader, writer) = io::split(stream);
    let (outgoing, mut queued) = mpsc::channel::<(u64, Vec<u8>)>(IN_FLIGHT);
    let pending: Arc<Mutex<BTreeMap<u64, Answer>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let closed = Arc::new(AtomicBool::new(false));
    let bytes = Arc::new(AtomicU64::new(0));

    let close = {
        let pending = Arc::clone(&pending);
        let closed = Arc::clone(&closed);
        move |error: &Error| {
            closed.store(true, Ordering::Release);
            let taken = mem::take(&mut *lock(&pending));
            for (_, answer) in taken {
                let _ = answer.send(Err(Error::busy(format!("the connection failed: {error}"))));
            }
        }
    };

    let write_close = close.clone();
    let write_pending = Arc::clone(&pending);
    let write_closed = Arc::clone(&closed);
    tokio::spawn(async move {
        let mut writer = writer;
        loop {
            let (id, message) = match time::timeout(IDLE_CLOSE, queued.recv()).await {
                Ok(Some(queued)) => queued,
                Err(_) if !lock(&write_pending).is_empty() => continue,
                _ => {
                    write_close(&Error::busy("the connection was idle"));
                    let _ = writer.shutdown().await;
                    return;
                }
            };
            if write_closed.load(Ordering::Acquire) {
                return;
            }

            if let Err(error) = write_message(&mut writer, id, &message).await {
                write_close(&error);
                return;
            }
        }
    });

    let read_pending = Arc::clone(&pending);
    let read_bytes = Arc::clone(&bytes);
    tokio::spawn(async move {
        let mut reader = reader;
        loop {
            match read_message(&mut reader, max_message).await {
                Ok((id, message)) => {
                    read_bytes.fetch_add(len_u64(message.len()), Ordering::AcqRel);
                    let answer = lock(&read_pending).remove(&id);
                    if let Some(answer) = answer {
                        let _ = answer.send(answered(&message));
                    }
                }
                Err(error) => {
                    close(&error);
                    return;
                }
            }
        }
    });

    Connection {
        outgoing,
        pending,
        permits: Arc::new(Semaphore::new(IN_FLIGHT)),
        born: Instant::now(),
        bytes,
        closed,
        next: AtomicU64::new(1),
    }
}

async fn write_message(
    writer: &mut (impl AsyncWrite + Unpin),
    id: u64,
    message: &[u8],
) -> Result<()> {
    let mut header = [0; 16];
    header[..8].copy_from_slice(&id.to_be_bytes());
    header[8..].copy_from_slice(&len_u64(message.len()).to_be_bytes());
    writer.write_all(&header).await?;
    writer.write_all(message).await?;
    writer.flush().await?;
    Ok(())
}

async fn read_message(
    reader: &mut (impl AsyncRead + Unpin),
    max_message: u64,
) -> Result<(u64, Vec<u8>)> {
    let id = reader.read_u64().await?;
    let length = reader.read_u64().await?;
    if length > max_message {
        return Err(Error::invalid(format!(
            "a peer message holds at most {max_message} bytes, not {length}"
        )));
    }

    let mut message = vec![0; usize::try_from(length)?];
    reader.read_exact(&mut message).await?;
    Ok((id, message))
}

// Serves the requests on one connection from another worker: each runs in
// a task of its own, at most `IN_FLIGHT` at once, and its answer goes back
// with its ID when it is ready.
pub(crate) async fn serve<S, H, F>(stream: S, max_message: u64, handler: H) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    H: Fn(Vec<u8>) -> F + Send + Sync + 'static,
    F: Future<Output = Result<Vec<u8>>> + Send + 'static,
{
    let (mut reader, writer) = io::split(stream);
    let (answers, mut ready) = mpsc::channel::<(u64, Vec<u8>)>(IN_FLIGHT);
    let writing = tokio::spawn(async move {
        let mut writer = writer;
        while let Some((id, message)) = ready.recv().await {
            write_message(&mut writer, id, &message).await?;
        }

        let _ = writer.shutdown().await;
        Ok::<(), Error>(())
    });

    let permits = Arc::new(Semaphore::new(IN_FLIGHT));
    let handler = Arc::new(handler);
    let result = loop {
        let (id, message) = match read_message(&mut reader, max_message).await {
            Ok(read) => read,
            Err(error) => break Err(error),
        };
        let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
            break Ok(());
        };
        let handler = Arc::clone(&handler);
        let answers = answers.clone();
        tokio::spawn(async move {
            let _permit = permit;
            // Only a failure that doesn't serialize goes unanswered; its
            // request then fails with the connection.
            if let Ok(encoded) = answer(handler(message).await) {
                let _ = answers.send((id, encoded)).await;
            }
        });
    };
    drop(answers);
    let written = writing.await?;
    match result {
        Err(error) if is_end(&error) => written,
        other => other,
    }
}

fn answer(reply: Result<Vec<u8>>) -> Result<Vec<u8>> {
    match reply {
        Ok(reply) => {
            let mut encoded = Vec::with_capacity(reply.len() + 1);
            encoded.push(0);
            encoded.extend_from_slice(&reply);
            Ok(encoded)
        }
        Err(error) => {
            let failure = Failure {
                category: error.category(),
                message: reason::of(&error),
            };
            let mut encoded = vec![1];
            encoded.extend(serde_json::to_vec(&failure)?);
            Ok(encoded)
        }
    }
}

fn answered(message: &[u8]) -> Result<Vec<u8>> {
    match message.split_first() {
        Some((0, reply)) => Ok(reply.to_vec()),
        Some((1, failure)) => Err(serde_json::from_slice::<Failure>(failure)?.error()),
        _ => Err(Error::invalid("a peer answer starts with its status")),
    }
}

fn is_end(error: &Error) -> bool {
    matches!(error, Error::Io(io) if io.kind() == ErrorKind::UnexpectedEof)
}

#[cfg(test)]
mod tests;
