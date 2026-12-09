mod tunnel;

use std::{
    fs, future, io,
    os::{
        fd::{AsFd as _, OwnedFd},
        unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    time::Duration,
};

use capsid_core::{ErrorReport, encoding};
use capsid_protocol::{FRAME_HEADER_BYTES, frame_length};
use rustix::event::{PollFd, PollFlags, Timespec};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{UnixListener, UnixStream, unix::SocketAddr},
    task::JoinSet,
    time::error::Elapsed,
};
use tokio_util::sync::CancellationToken;
pub use tunnel::Tunnel;

use crate::{
    Error, Event, GossipMessage, Handle, IdentityStore, LOCAL_API_VERSION, PeerId, Result, Status,
    VERSION, config::StreamClass,
};

pub(crate) const MAX_LOCAL_FRAME_BYTES: usize = 8 * 1024 * 1024;

const APPLICATION_SOCKET: &str = "peer.sock";

const CONTROL_SOCKET: &str = "control.sock";

const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

const CLIENT_GRACE: Duration = Duration::from_secs(1);

const HANGUP_POLL: Duration = Duration::from_millis(20);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<T> {
    version: u32,
    body: T,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LocalRequest {
    Inspect,

    Request {
        peer: PeerId,

        protocol: String,

        #[serde(with = "encoding")]
        bytes: Vec<u8>,
    },

    Open {
        peer: PeerId,

        protocol: String,
    },

    Publish {
        topic: String,

        #[serde(with = "encoding")]
        bytes: Vec<u8>,
    },

    Subscribe {
        topic: String,
    },

    Revoke {
        peer: PeerId,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LocalReply {
    Inspected(Box<Inspection>),

    Response {
        #[serde(with = "encoding")]
        bytes: Vec<u8>,
    },

    Opened,

    Published,

    Subscribed {
        topic: String,
    },

    Gossip(GossipMessage),

    Revoked {
        peer: PeerId,
    },

    Error {
        message: String,
        uncertain: bool,
    },
}

#[derive(Serialize, Deserialize)]
pub struct Inspection {
    pub capability_version: u32,

    pub status: Status,

    pub active_streams: usize,

    pub waiting_control_opens: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Application,

    Control,
}

impl Access {
    fn permits(self, request: &LocalRequest, handle: &Handle) -> bool {
        match request {
            LocalRequest::Inspect | LocalRequest::Revoke { .. } => true,
            LocalRequest::Open { protocol, .. } | LocalRequest::Request { protocol, .. } => {
                (handle.class(protocol) == StreamClass::Priority) == (self == Self::Control)
            }
            LocalRequest::Publish { .. } | LocalRequest::Subscribe { .. } => {
                self == Self::Application
            }
        }
    }
}

pub struct LocalServer {
    endpoint: Endpoint,
    handle: Handle,
}

impl LocalServer {
    pub fn bind(handle: Handle, directory: &Path) -> Result<Self> {
        Ok(Self {
            endpoint: Endpoint::bind(directory, &handle)?,
            handle,
        })
    }

    pub async fn run(self, cancellation: CancellationToken) -> Result<()> {
        let limits = self.handle.status().limits;
        let deadline = limits.operation_timeout().saturating_add(CLIENT_GRACE);
        let mut application = Clients::new(Access::Application, limits.commands);
        let mut control = Clients::new(Access::Control, limits.management_streams);
        let result = loop {
            let step = tokio::select! {
                () = cancellation.cancelled() => break Ok(()),
                accepted = self.endpoint.application.listener.accept() => {
                    application.admit(accepted, &self.handle, deadline)
                }
                accepted = accept_control(&self.endpoint.control) => {
                    control.admit(accepted, &self.handle, deadline)
                }
                Some(result) = application.tasks.join_next(), if !application.tasks.is_empty() => {
                    result.map(drop).map_err(Error::from)
                }
                Some(result) = control.tasks.join_next(), if !control.tasks.is_empty() => {
                    result.map(drop).map_err(Error::from)
                }
            };
            if let Err(error) = step {
                break Err(error);
            }
        };
        application.tasks.shutdown().await;
        control.tasks.shutdown().await;
        let cleanup = self.endpoint.close().map_err(Error::Io);
        if let Err(error) = &cleanup {
            self.handle.record_failure(error);
        }
        result.and(cleanup)
    }
}

type ClientResult = std::result::Result<Result<()>, Elapsed>;

struct Clients {
    access: Access,
    limit: usize,
    tasks: JoinSet<ClientResult>,
}

impl Clients {
    fn new(access: Access, limit: usize) -> Self {
        Self {
            access,
            limit,
            tasks: JoinSet::new(),
        }
    }

    // Client failures are returned on that client's socket. Task panics stop
    // the server. Completed handlers are reaped before testing capacity so
    // stale task records cannot reject a newly admitted request.
    fn admit(
        &mut self,
        accepted: io::Result<(UnixStream, SocketAddr)>,
        handle: &Handle,
        deadline: Duration,
    ) -> Result<()> {
        let (stream, _) = accepted?;
        while let Some(result) = self.tasks.try_join_next() {
            let _ = result?;
        }

        if self.tasks.len() >= self.limit || !same_user(&stream) {
            return Ok(());
        }

        let handle = handle.clone();
        let access = self.access;
        self.tasks.spawn(async move {
            tokio::time::timeout(deadline, client(stream, handle, access)).await
        });
        Ok(())
    }
}

async fn client(mut stream: UnixStream, handle: Handle, access: Access) -> Result<()> {
    let request: LocalRequest = tokio::time::timeout(REQUEST_TIMEOUT, receive_local(&mut stream))
        .await
        .map_err(|_| Error::Timeout)
        .and_then(|result| result)
        .inspect_err(|error| handle.record_failure(error))?;
    let result = if access.permits(&request, &handle) {
        let descriptor = stream.as_fd().try_clone_to_owned()?;
        tokio::select! {
            biased;
            result = client_closed(descriptor) => result,
            result = execute(request, &mut stream, &handle) => result,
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
            &LocalReply::Error {
                message: error.report().to_string(),
                uncertain,
            },
        )
        .await?;
    }
    Ok(())
}

async fn client_closed(descriptor: OwnedFd) -> Result<()> {
    let hangup = PollFlags::HUP | PollFlags::ERR;
    loop {
        // A write half-close still permits a response. Wait for full hangup so
        // quiet subscriptions and unanswered requests cancel without losing it.
        let mut events = [PollFd::new(&descriptor, hangup)];
        rustix::event::poll(
            &mut events,
            Some(&Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            }),
        )
        .map_err(io::Error::from)?;
        if events[0].revents().intersects(hangup) {
            return Ok(());
        }

        tokio::time::sleep(HANGUP_POLL).await;
    }
}

async fn execute(request: LocalRequest, stream: &mut UnixStream, handle: &Handle) -> Result<()> {
    let reply = match request {
        LocalRequest::Inspect => LocalReply::Inspected(Box::new(Inspection {
            capability_version: VERSION,
            status: handle.status(),
            active_streams: handle.active_streams(),
            waiting_control_opens: handle.waiting_control_opens(),
        })),
        LocalRequest::Request {
            peer,
            protocol,
            bytes,
        } => LocalReply::Response {
            bytes: handle.request(peer, &protocol, &bytes).await?,
        },
        LocalRequest::Open { peer, protocol } => {
            return open(stream, handle, peer, &protocol).await;
        }
        LocalRequest::Publish { topic, bytes } => {
            handle.publish(&topic, bytes).await?;
            LocalReply::Published
        }
        LocalRequest::Subscribe { topic } => return subscribe(stream, handle, topic).await,
        LocalRequest::Revoke { peer } => {
            handle.revoke(peer).await?;
            LocalReply::Revoked { peer }
        }
    };
    send(stream, &reply).await
}

async fn open(
    stream: &mut UnixStream,
    handle: &Handle,
    peer: PeerId,
    protocol: &str,
) -> Result<()> {
    let mut remote = handle.open(peer, protocol).await?;
    send(stream, &LocalReply::Opened).await?;
    // The stream codec carries completion and failure out of band from
    // application bytes. Never append an outer JSON reply after Open.
    let _ = tunnel::serve(stream, &mut remote).await;
    Ok(())
}

async fn subscribe(stream: &mut UnixStream, handle: &Handle, topic: String) -> Result<()> {
    let mut events = handle.events();
    handle.subscribe(&topic).await?;
    send(
        stream,
        &LocalReply::Subscribed {
            topic: topic.clone(),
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
            send(stream, &LocalReply::Gossip(message)).await?;
        }
    }
}

pub async fn connect_local(directory: &Path, request: &LocalRequest) -> Result<UnixStream> {
    if matches!(request, LocalRequest::Inspect | LocalRequest::Revoke { .. })
        && directory.join(CONTROL_SOCKET).try_exists()?
    {
        return connect_control(directory, request).await;
    }
    connect_socket(directory.join(APPLICATION_SOCKET), request).await
}

pub async fn connect_control(directory: &Path, request: &LocalRequest) -> Result<UnixStream> {
    connect_socket(directory.join(CONTROL_SOCKET), request).await
}

async fn connect_socket(path: PathBuf, request: &LocalRequest) -> Result<UnixStream> {
    let mut stream = UnixStream::connect(path).await?;
    if !same_user(&stream) {
        return Err(Error::Unauthorized);
    }

    send(&mut stream, request).await?;
    Ok(stream)
}

fn encoded_length(length: usize) -> Result<u32> {
    if length == 0 || length > MAX_LOCAL_FRAME_BYTES {
        return Err(Error::Protocol("local frame is empty or exceeds limit"));
    }
    Ok(length as u32)
}

async fn send<T: Serialize>(stream: &mut (impl AsyncWrite + Unpin), value: &T) -> Result<()> {
    let bytes = serde_json::to_vec(&Envelope {
        version: LOCAL_API_VERSION,
        body: value,
    })?;
    stream.write_u32(encoded_length(bytes.len())?).await?;
    stream.write_all(&bytes).await?;
    stream.flush().await?;
    Ok(())
}

pub async fn receive_local<T: DeserializeOwned>(
    stream: &mut (impl AsyncRead + Unpin),
) -> Result<T> {
    let mut header = [0; FRAME_HEADER_BYTES];
    stream.read_exact(&mut header).await?;
    let mut bytes = vec![0; frame_length(header, MAX_LOCAL_FRAME_BYTES)?];
    stream.read_exact(&mut bytes).await?;
    let envelope: Envelope<T> = serde_json::from_slice(&bytes)?;
    if envelope.version != LOCAL_API_VERSION {
        return Err(Error::Protocol("unsupported local API version"));
    }
    Ok(envelope.body)
}

struct Endpoint {
    application: Socket,
    control: Option<Socket>,
    _lock: IdentityStore,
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

    fn bind(directory: &Path, handle: &Handle) -> Result<Self> {
        let metadata = fs::symlink_metadata(directory)?;
        let user = rustix::process::getuid().as_raw();
        if !metadata.is_dir() || metadata.uid() != user || metadata.mode() & 0o077 != 0 {
            return Err(Error::Invalid("local peer directory must be private"));
        }

        let lock = IdentityStore::open(directory)?;
        let application = Socket::bind(directory.join(APPLICATION_SOCKET), user)?;
        let control = handle
            .configured_priority()
            .then(|| Socket::bind(directory.join(CONTROL_SOCKET), user))
            .transpose()?;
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
                    Error::SocketNotOwned,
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
                Error::SocketReplaced,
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

async fn accept_control(socket: &Option<Socket>) -> io::Result<(UnixStream, SocketAddr)> {
    match socket {
        Some(socket) => socket.listener.accept().await,
        None => future::pending().await,
    }
}
