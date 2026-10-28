//! Private Unix API and bounded demonstration handlers for standalone peers.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::os::fd::{AsFd as _, OwnedFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::{Error, Event, Handle, Incoming, PeerId, Result, Runtime};

mod tunnel;
pub use tunnel::Tunnel;

pub(crate) const LOCAL_FRAME_BYTES: usize = 8 * 1024 * 1024;
const OBJECT_RESPONSE: &[u8] = b"cell-object-v1\0";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Envelope<T> {
    version: u32,
    body: T,
}

/// Private local requests. These are never registered as remote peer protocols.
#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    /// Inspect connection state and locally served object digests.
    Inspect,
    /// Exchange one bounded frame with an authorized application peer.
    Request {
        /// Explicit remote identity.
        peer: PeerId,
        /// Configured protocol name.
        protocol: String,
        /// Opaque binary request.
        bytes: Vec<u8>,
    },
    /// Open a raw binary stream after one successful local reply.
    Open {
        /// Explicit remote identity.
        peer: PeerId,
        /// Configured protocol name.
        protocol: String,
    },
    /// Publish one application message.
    Publish {
        /// Allowed local topic name.
        topic: String,
        /// Opaque payload.
        bytes: Vec<u8>,
    },
    /// Receive accepted gossip events until cancellation, lag, or deadline.
    Subscribe {
        /// Allowed local topic name.
        topic: String,
    },
    /// Announce one locally served object digest.
    Announce {
        /// Allowed local topic name.
        topic: String,
        /// SHA-256 digest of a locally served object.
        digest: String,
    },
    /// Fetch through `objects-v1` and verify the resulting bytes.
    Fetch {
        /// Explicit serving peer.
        peer: PeerId,
        /// Expected SHA-256 digest.
        digest: String,
    },
    /// Revoke peer connectivity in this runtime incarnation.
    Revoke {
        /// Explicit remote identity.
        peer: PeerId,
    },
}

/// Private local response. Payload contents never enter runtime diagnostics.
#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Reply {
    /// Successful bounded JSON result.
    Ok {
        /// Status, binary data, or accepted event, depending on the request.
        value: serde_json::Value,
    },
    /// Explicit failure without automatic operation replay.
    Error {
        /// Bounded category and diagnostic.
        message: String,
        /// Whether dispatch began before the failure.
        uncertain: bool,
    },
}

/// Immutable bounded opaque objects used by the standalone demonstration.
#[derive(Clone, Default)]
pub struct Objects(BTreeMap<String, Arc<Vec<u8>>>);

impl Objects {
    /// Read at most 16 objects that fit with the bounded protocol response header.
    pub async fn load(paths: &[PathBuf], maximum_bytes: usize) -> io::Result<Self> {
        if paths.len() > 16 || maximum_bytes > 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "object store limit exceeded",
            ));
        }
        let mut objects = BTreeMap::new();
        for path in paths {
            let file = tokio::fs::File::open(path).await?;
            let mut bytes = Vec::new();
            file.take(maximum_bytes as u64 + 1)
                .read_to_end(&mut bytes)
                .await?;
            if bytes.len().saturating_add(OBJECT_RESPONSE.len() + 1) > maximum_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "object exceeds frame limit",
                ));
            }
            objects.insert(digest(&bytes), Arc::new(bytes));
        }
        Ok(Self(objects))
    }
}

/// Stable content identity for the application example.
pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Validate an object announcement's shape. Content validity requires fetching and hashing it.
/// This deliberately makes no claim about a ledger or application signature.
pub fn valid_announcement(bytes: &[u8]) -> bool {
    bytes.len() == 64
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
}

fn object_reply(status: u8, bytes: &[u8]) -> Vec<u8> {
    let mut response = Vec::with_capacity(OBJECT_RESPONSE.len() + 1 + bytes.len());
    response.extend_from_slice(OBJECT_RESPONSE);
    response.push(status);
    response.extend_from_slice(bytes);
    response
}

fn object_payload(response: &[u8]) -> Result<&[u8]> {
    let Some((status, payload)) = response
        .strip_prefix(OBJECT_RESPONSE)
        .and_then(|bytes| bytes.split_first())
    else {
        return Err(Error::Protocol("invalid object response"));
    };
    match *status {
        0 => Ok(payload),
        1 => Err(Error::Protocol("object not found")),
        2 => Err(Error::Protocol("invalid object digest")),
        _ => Err(Error::Protocol("invalid object response")),
    }
}

/// Own a private local socket and bounded echo/object handlers until cancellation.
///
/// The caller must use the same private directory that supplied the runtime identity.
/// The socket and lock are checked against the invoking user. Application peers never
/// receive a route to this API through the swarm.
pub async fn serve(
    mut runtime: Runtime,
    directory: &Path,
    objects: Objects,
    echo: bool,
    cancellation: CancellationToken,
) -> Result<()> {
    let handle = runtime.handle();
    let mut incoming = runtime.take_incoming()?;
    let server = Server::bind(handle.clone(), directory, objects.clone())?;
    let api_cancelled = cancellation.child_token();
    let mut api = JoinSet::new();
    let server_cancelled = api_cancelled.clone();
    api.spawn(server.run(server_cancelled));
    let mut handlers = JoinSet::new();
    let maximum = handle.status().limits.streams;
    let result = loop {
        tokio::select! {
            () = cancellation.cancelled() => break Ok(()),
            Some(result) = api.join_next() => {
                break result.map_err(|error| Error::Io(io::Error::other(error))).and_then(|result| result);
            }
            incoming = incoming.recv() => {
                let Some(incoming) = incoming else { break Err(Error::Closed); };
                if let Err(error) = reap(&mut handlers) { break Err(error); }
                if handlers.len() >= maximum { continue; }
                let objects = objects.clone();
                handlers.spawn(async move { serve_example(incoming, objects, echo).await });
            }
            Some(result) = handlers.join_next(), if !handlers.is_empty() => {
                if let Err(error) = result { break Err(Error::Io(io::Error::other(error))); }
            }
        }
    };
    api_cancelled.cancel();
    handlers.abort_all();
    while handlers.join_next().await.is_some() {}
    let mut api_result = Ok(());
    while let Some(result) = api.join_next().await {
        if let Err(error) = result
            .map_err(|error| Error::Io(io::Error::other(error)))
            .and_then(|result| result)
        {
            api_result = Err(error);
        }
    }
    let stopped = runtime.shutdown().await;
    result.and(api_result).and(stopped)
}

/// Private local API server for a runtime owned by an embedding host role.
/// It never consumes remote protocol handlers or starts another swarm.
pub struct Server {
    endpoint: Endpoint,
    handle: Handle,
    objects: Objects,
}

impl Server {
    /// Bind a private socket while holding the identity directory's exclusive API lock.
    pub fn bind(handle: Handle, directory: &Path, objects: Objects) -> io::Result<Self> {
        Ok(Self {
            endpoint: Endpoint::bind(directory, handle.configured_priority())?,
            handle,
            objects,
        })
    }

    /// Serve bounded local calls and collect all local handlers before returning.
    pub async fn run(self, cancellation: CancellationToken) -> Result<()> {
        let mut clients = JoinSet::new();
        let mut control = JoinSet::new();
        let limits = self.handle.status().limits;
        let deadline = Duration::from_secs(limits.operation_seconds);
        let client_deadline = deadline.saturating_add(Duration::from_secs(1));
        let result = loop {
            tokio::select! {
                () = cancellation.cancelled() => break Ok(()),
                accepted = self.endpoint.application.listener.accept() => {
                    let (stream, _) = match accepted { Ok(value) => value, Err(error) => break Err(Error::Io(error)) };
                    if let Err(error) = reap(&mut clients) { break Err(error); }
                    if clients.len() >= limits.commands { continue; }
                    if !same_user(&stream) { continue; }
                    let handle = self.handle.clone();
                    let objects = self.objects.clone();
                    clients.spawn(async move {
                        tokio::time::timeout(client_deadline, client(stream, handle, objects, false)).await
                    });
                }
                accepted = accept_control(&self.endpoint.control) => {
                    let (stream, _) = match accepted { Ok(value) => value, Err(error) => break Err(Error::Io(error)) };
                    if let Err(error) = reap(&mut control) { break Err(error); }
                    if control.len() >= limits.management_streams { continue; }
                    if !same_user(&stream) { continue; }
                    let handle = self.handle.clone();
                    let objects = self.objects.clone();
                    control.spawn(async move {
                        tokio::time::timeout(client_deadline, client(stream, handle, objects, true)).await
                    });
                }
                Some(result) = clients.join_next(), if !clients.is_empty() => {
                    if let Err(error) = result { break Err(Error::Io(io::Error::other(error))); }
                }
                Some(result) = control.join_next(), if !control.is_empty() => {
                    if let Err(error) = result { break Err(Error::Io(io::Error::other(error))); }
                }
            }
        };
        clients.shutdown().await;
        control.shutdown().await;
        let cleanup = self.endpoint.close().map_err(Error::Io);
        if let Err(error) = &cleanup {
            self.handle.record_failure(error);
        }
        result.and(cleanup)
    }
}

// Client failures are returned on that client's socket. Task panics stop the
// server. Reap completed handlers before testing capacity so stale task records
// cannot reject a newly admitted request.
fn reap<T: 'static>(tasks: &mut JoinSet<T>) -> Result<()> {
    while let Some(result) = tasks.try_join_next() {
        result.map_err(|error| Error::Io(io::Error::other(error)))?;
    }
    Ok(())
}

/// Serve the explicitly configured echo and opaque-object demonstration protocols.
/// Management streams are always rejected by these application-only handlers.
pub async fn serve_example(mut incoming: Incoming, objects: Objects, echo: bool) -> Result<()> {
    if incoming.management {
        return Err(Error::Unauthorized);
    }
    let bytes = incoming.stream.read_frame().await?;
    let response = match incoming.protocol.as_str() {
        "echo-v1" if echo => bytes,
        "objects-v1" => {
            if !valid_announcement(&bytes) {
                object_reply(2, &[])
            } else if let Some(object) = objects.0.get(
                std::str::from_utf8(&bytes)
                    .map_err(|_| Error::Protocol("invalid object digest"))?,
            ) {
                object_reply(0, object)
            } else {
                object_reply(1, &[])
            }
        }
        _ => return Err(Error::Unauthorized),
    };
    incoming.stream.write_frame(&response).await?;
    incoming.stream.shutdown().await?;
    Ok(())
}

async fn client(
    mut stream: UnixStream,
    handle: Handle,
    objects: Objects,
    priority: bool,
) -> Result<()> {
    let request: Request = tokio::time::timeout(Duration::from_secs(2), receive(&mut stream))
        .await
        .map_err(|_| Error::Timeout)
        .and_then(|result| result)
        .inspect_err(|error| handle.record_failure(error))?;
    let allowed = match &request {
        Request::Inspect | Request::Revoke { .. } => true,
        Request::Open { protocol, .. } | Request::Request { protocol, .. } => {
            handle.priority_protocol(protocol) == priority
        }
        _ => !priority,
    };
    let result = if allowed {
        let descriptor = stream.as_fd().try_clone_to_owned()?;
        tokio::select! {
            biased;
            result = client_closed(descriptor) => result,
            result = execute(request, &mut stream, &handle, &objects) => result,
        }
    } else {
        handle.record_failure(&Error::Unauthorized);
        Err(Error::Unauthorized)
    };
    if let Err(error) = result {
        let uncertain = matches!(error, Error::Uncertain(_));
        // Runtime errors use bounded categories; never echo a request payload.
        send(
            &mut stream,
            &Reply::Error {
                message: error.to_string(),
                uncertain,
            },
        )
        .await?;
    }
    Ok(())
}

async fn client_closed(descriptor: OwnedFd) -> Result<()> {
    loop {
        // A write half-close still permits a response. Wait for full hangup so
        // quiet subscriptions and unanswered requests cancel without losing it.
        let mut events = [rustix::event::PollFd::new(
            &descriptor,
            rustix::event::PollFlags::HUP | rustix::event::PollFlags::ERR,
        )];
        rustix::event::poll(
            &mut events,
            Some(&rustix::event::Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            }),
        )
        .map_err(io::Error::from)?;
        if events[0]
            .revents()
            .intersects(rustix::event::PollFlags::HUP | rustix::event::PollFlags::ERR)
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn execute(
    request: Request,
    stream: &mut UnixStream,
    handle: &Handle,
    objects: &Objects,
) -> Result<()> {
    let value = match request {
        Request::Inspect => serde_json::json!({
            "capability_version": crate::VERSION,
            "status": handle.status(),
            "active_streams": handle.active_streams(),
            "waiting_control_opens": handle.waiting_control_opens(),
            "objects": objects.0.keys().collect::<Vec<_>>(),
        }),
        Request::Request {
            peer,
            protocol,
            bytes,
        } => {
            serde_json::json!({"bytes": handle.request(peer, &protocol, &bytes).await?})
        }
        Request::Open { peer, protocol } => {
            let mut remote = handle.open(peer, &protocol).await?;
            send(
                stream,
                &Reply::Ok {
                    value: serde_json::json!({"opened": true}),
                },
            )
            .await?;
            // The stream codec carries completion and failure out of band from
            // application bytes. Never append an outer JSON reply after Open.
            let _ = tunnel::serve(stream, &mut remote).await;
            return Ok(());
        }
        Request::Publish { topic, bytes } => {
            handle.publish(&topic, bytes).await?;
            serde_json::json!({"accepted": true})
        }
        Request::Announce { topic, digest } => {
            if !objects.0.contains_key(&digest) {
                return Err(Error::Protocol("object not served by this peer"));
            }
            handle.publish(&topic, digest.into_bytes()).await?;
            serde_json::json!({"accepted": true})
        }
        Request::Fetch {
            peer,
            digest: expected,
        } => {
            if !valid_announcement(expected.as_bytes()) {
                return Err(Error::Protocol("invalid object digest"));
            }
            let response = handle
                .request(peer, "objects-v1", expected.as_bytes())
                .await?;
            let bytes = object_payload(&response)?;
            if digest(bytes) != expected {
                return Err(Error::Protocol("object content digest mismatch"));
            }
            serde_json::json!({"digest": expected, "bytes": bytes})
        }
        Request::Subscribe { topic } => {
            let mut events = handle.events();
            handle.subscribe(&topic, true).await?;
            send(
                stream,
                &Reply::Ok {
                    value: serde_json::json!({"subscribed": topic}),
                },
            )
            .await?;
            loop {
                let event = events
                    .recv()
                    .await
                    .map_err(|_| Error::Protocol("subscriber lagged or runtime closed"))?;
                if let Event::Gossip(message) = event
                    && message.topic == topic
                {
                    send(
                        stream,
                        &Reply::Ok {
                            value: serde_json::to_value(message).map_err(io::Error::other)?,
                        },
                    )
                    .await?;
                }
            }
        }
        Request::Revoke { peer } => {
            handle.revoke(peer).await?;
            serde_json::json!({"revoked": peer})
        }
    };
    send(stream, &Reply::Ok { value }).await
}

/// Connect to a private local endpoint and send one bounded request.
/// Read the reply with `receive`. After a successful `Open`, wrap the stream in `Tunnel`.
pub async fn connect(directory: &Path, request: &Request) -> Result<UnixStream> {
    if matches!(request, Request::Inspect | Request::Revoke { .. })
        && directory.join("control.sock").try_exists()?
    {
        return connect_priority(directory, request).await;
    }
    connect_socket(directory.join("peer.sock"), request).await
}

/// Connect to the reserved local control interface. Only priority protocol opens
/// and inspection are accepted; ordinary application work uses `connect`.
pub async fn connect_priority(directory: &Path, request: &Request) -> Result<UnixStream> {
    connect_socket(directory.join("control.sock"), request).await
}

async fn connect_socket(path: PathBuf, request: &Request) -> Result<UnixStream> {
    let mut stream = UnixStream::connect(path).await?;
    if stream.peer_cred()?.uid() != rustix::process::getuid().as_raw() {
        return Err(Error::Unauthorized);
    }
    send(&mut stream, request).await?;
    Ok(stream)
}

/// Write a bounded local JSON frame.
pub async fn send<T: Serialize>(stream: &mut (impl AsyncWrite + Unpin), value: &T) -> Result<()> {
    let bytes = serde_json::to_vec(&Envelope {
        version: crate::LOCAL_API_VERSION,
        body: value,
    })
    .map_err(io::Error::other)?;
    if bytes.len() > LOCAL_FRAME_BYTES {
        return Err(Error::Protocol("local frame exceeds limit"));
    }
    stream.write_u32(bytes.len() as u32).await?;
    stream.write_all(&bytes).await?;
    stream.flush().await?;
    Ok(())
}

/// Read a bounded local JSON frame. Reject lengths before allocating payload memory.
pub async fn receive<T: serde::de::DeserializeOwned>(
    stream: &mut (impl AsyncRead + Unpin),
) -> Result<T> {
    let length = stream.read_u32().await? as usize;
    if length > LOCAL_FRAME_BYTES {
        return Err(Error::Protocol("local frame exceeds limit"));
    }
    let mut bytes = vec![0; length];
    stream.read_exact(&mut bytes).await?;
    let envelope: Envelope<T> =
        serde_json::from_slice(&bytes).map_err(|_| Error::Protocol("invalid local message"))?;
    if envelope.version != crate::LOCAL_API_VERSION {
        return Err(Error::Protocol("unsupported local API version"));
    }
    Ok(envelope.body)
}

struct Endpoint {
    application: Socket,
    control: Option<Socket>,
    _lock: crate::IdentityStore,
}

struct Socket {
    listener: UnixListener,
    path: PathBuf,
    device: u64,
    inode: u64,
    removed: bool,
}

impl Endpoint {
    fn close(mut self) -> io::Result<()> {
        let application = self.application.remove();
        let control = match &mut self.control {
            Some(socket) => socket.remove(),
            None => Ok(()),
        };
        application.and(control)
    }

    fn bind(directory: &Path, priority: bool) -> io::Result<Self> {
        let metadata = fs::symlink_metadata(directory)?;
        let user = rustix::process::getuid().as_raw();
        if !metadata.is_dir() || metadata.uid() != user || metadata.mode() & 0o077 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "local peer directory must be private",
            ));
        }
        let lock = crate::IdentityStore::open(directory)?;
        let application = Socket::bind(directory.join("peer.sock"), user)?;
        let control = if priority {
            Some(Socket::bind(directory.join("control.sock"), user)?)
        } else {
            None
        };
        Ok(Self {
            application,
            control,
            _lock: lock,
        })
    }
}

impl Socket {
    fn bind(path: PathBuf, user: u32) -> io::Result<Self> {
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_socket() && metadata.uid() == user => {
                fs::remove_file(&path)?
            }
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "peer socket path is not an owned socket",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let listener = UnixListener::bind(&path)?;
        let metadata = fs::symlink_metadata(&path)?;
        let socket = Self {
            listener,
            path,
            device: metadata.dev(),
            inode: metadata.ino(),
            removed: false,
        };
        fs::set_permissions(&socket.path, fs::Permissions::from_mode(0o600))?;
        Ok(socket)
    }

    fn remove(&mut self) -> io::Result<()> {
        let metadata = match fs::symlink_metadata(&self.path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.removed = true;
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        if !metadata.file_type().is_socket()
            || metadata.dev() != self.device
            || metadata.ino() != self.inode
        {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "peer socket path changed during its lifetime",
            ));
        }
        fs::remove_file(&self.path)?;
        self.removed = true;
        Ok(())
    }
}

impl Drop for Socket {
    fn drop(&mut self) {
        // The enclosing endpoint holds the directory lock until its sockets drop.
        if !self.removed {
            let _ = self.remove();
        }
    }
}

fn same_user(stream: &UnixStream) -> bool {
    stream
        .peer_cred()
        .is_ok_and(|credentials| credentials.uid() == rustix::process::getuid().as_raw())
}

async fn accept_control(
    socket: &Option<Socket>,
) -> io::Result<(UnixStream, tokio::net::unix::SocketAddr)> {
    match socket {
        Some(socket) => socket.listener.accept().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod object_reply_tests {
    use super::*;

    #[test]
    fn object_replies_distinguish_payloads_and_bounded_failures() -> Result<()> {
        let payload = b"opaque\0\xffobject";
        assert_eq!(object_payload(&object_reply(0, payload))?, payload);
        assert!(matches!(
            object_payload(&object_reply(1, &[])),
            Err(Error::Protocol("object not found"))
        ));
        assert!(matches!(
            object_payload(&object_reply(2, &[])),
            Err(Error::Protocol("invalid object digest"))
        ));
        assert!(matches!(
            object_payload(b"unversioned bytes"),
            Err(Error::Protocol("invalid object response"))
        ));
        Ok(())
    }
}
