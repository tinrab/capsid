mod credential;
mod error;
mod exchange;
mod files;
mod framed;
mod https;
mod peer_data;
pub mod ssh;
#[cfg(test)]
mod testing;

use std::{
    fs::File,
    future::Future,
    io::{self, Seek},
    num::{NonZeroU16, NonZeroU32},
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use capsid_image::{MAX_SOURCE_BYTES, pack_layout};
use capsid_model::{
    Category, InstanceId, NodeId, RequestId, TransferId,
    api::{self, CopyRequest, SecretMetadata, route},
};
use capsid_protocol::{ContentDigest, copy::Receipt};
use futures_util::TryStreamExt;
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    Method, StatusCode,
    body::{Bytes, Frame},
    header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderMap, HeaderValue},
};
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::UnixStream,
};
use tokio_util::io::ReaderStream;

pub use crate::{
    error::{Error, Result},
    framed::Framed,
    https::{Credentials, Server},
};

type Body = UnsyncBoxBody<Bytes, io::Error>;

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

pub type Attachment = Box<dyn Stream>;

pub type Handoff<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

pub enum DelegatedCopy {
    Stream(Attachment),
    Complete(Receipt),
}

// Completes an operation the daemon handed to a peer worker. Only a client
// with a delegate asks the daemon for such a reply; the others are proxied.
pub trait Delegate: Send + Sync {
    fn control<'a>(&'a self, client: &'a Client, delegation: &'a [u8]) -> Handoff<'a, Vec<u8>>;

    fn attach<'a>(&'a self, client: &'a Client, delegation: &'a [u8]) -> Handoff<'a, Attachment>;

    fn tcp<'a>(
        &'a self,
        client: &'a Client,
        delegation: &'a [u8],
        instance: InstanceId,
        port: NonZeroU16,
    ) -> Handoff<'a, Attachment>;

    fn copy<'a>(
        &'a self,
        client: &'a Client,
        delegation: &'a [u8],
        request: &'a CopyRequest,
    ) -> Handoff<'a, DelegatedCopy>;
}

const ATTACH_TIMEOUT: Duration = Duration::from_secs(5);
const ATTACH_RETRY_DELAY: Duration = Duration::from_millis(50);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);
const IMAGE_TRANSFER_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Clone, Copy)]
enum Upgrade {
    Exec,
    Tcp {
        instance: InstanceId,
        port: NonZeroU16,
    },
}

impl Upgrade {
    fn protocol(self) -> &'static str {
        match self {
            Self::Exec => api::EXEC_PROTOCOL,
            Self::Tcp { .. } => api::TCP_PROTOCOL,
        }
    }
}

enum Endpoint {
    Local {
        socket: PathBuf,
        expected_pid: Option<NonZeroU32>,
    },
    Ssh(ssh::Transport),
    Https(Box<https::Https>),
}

pub struct Client {
    endpoint: Endpoint,
    transfer: TransferId,
    leader: LeaderNotice,
    delegate: Option<Arc<dyn Delegate>>,
    project: Option<String>,
    // Set when a follower refused the last request, so it can go to the next controller.
    refused_by_follower: AtomicBool,
}

#[derive(Clone, Default)]
pub struct LeaderNotice(Arc<Mutex<Option<String>>>);

impl LeaderNotice {
    pub fn get(&self) -> Option<String> {
        lock(&self.0).clone()
    }

    fn set(&self, leader: String) {
        *lock(&self.0) = Some(leader);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) async fn with_deadline<T>(
    timeout: Duration,
    what: &str,
    future: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::time::timeout(timeout, future)
        .await
        .map_err(|_| Error::timed_out(format!("{what} timed out")))?
}

impl Client {
    pub fn ssh(endpoint: ssh::Endpoint) -> Result<Self> {
        Ok(Self {
            endpoint: Endpoint::Ssh(ssh::Transport::create(endpoint)?),
            transfer: TransferId::new(),
            leader: LeaderNotice::default(),
            delegate: None,
            project: None,
            refused_by_follower: AtomicBool::new(false),
        })
    }

    // A client of a cluster's network API, which sends the credentials' token
    // and acts in its project.
    pub fn https(credentials: &Credentials) -> Result<Self> {
        Ok(Self {
            endpoint: Endpoint::Https(Box::new(https::Https::create(credentials)?)),
            transfer: TransferId::new(),
            leader: LeaderNotice::default(),
            delegate: None,
            project: credentials.project.clone(),
            refused_by_follower: AtomicBool::new(false),
        })
    }

    pub fn delegating(mut self, delegate: Arc<dyn Delegate>) -> Self {
        self.delegate = Some(delegate);
        self
    }

    // Selects the project every request acts in, by name or ID, or `*` for
    // every project; without one the daemon picks the caller's default.
    pub fn in_project(mut self, project: Option<String>) -> Self {
        self.project = project;
        self
    }

    pub fn lists_all_projects(&self) -> bool {
        self.project.as_deref() == Some(api::ALL_PROJECTS)
    }

    fn delegate(&self) -> Result<&dyn Delegate> {
        self.delegate.as_deref().ok_or_else(|| {
            Error::internal("daemon delegated an operation this client did not accept")
        })
    }

    async fn connect(&self) -> Result<Attachment> {
        match &self.endpoint {
            Endpoint::Local {
                socket,
                expected_pid,
            } => {
                let stream = UnixStream::connect(socket).await.map_err(|error| {
                    Error::from(error).context(format!("connect to {}", socket.display()))
                })?;
                if let Some(expected) = expected_pid {
                    let actual = stream
                        .peer_cred()?
                        .pid()
                        .and_then(|pid| u32::try_from(pid).ok());
                    if actual != Some(expected.get()) {
                        let actual = actual
                            .map_or_else(|| "an unavailable PID".to_owned(), |pid| pid.to_string());
                        return Err(Error::denied(format!(
                            "socket {} belongs to process {}, not selected service process {}; check the selected service and socket",
                            socket.display(),
                            actual,
                            expected
                        )));
                    }
                }
                Ok(Box::new(stream))
            }
            Endpoint::Ssh(transport) => Ok(Box::new(transport.connect()?)),
            Endpoint::Https(https) => https.connect().await,
        }
    }

    pub async fn attach_exec(&self, path: &str) -> Result<Attachment> {
        self.attach_stream(path, Upgrade::Exec).await
    }

    pub async fn attach_tcp(&self, instance: InstanceId, port: NonZeroU16) -> Result<Attachment> {
        self.attach_stream(
            &route::instance_tcp(instance, port),
            Upgrade::Tcp { instance, port },
        )
        .await
    }

    async fn attach_stream(&self, path: &str, kind: Upgrade) -> Result<Attachment> {
        with_deadline(
            ATTACH_TIMEOUT,
            "attachment handshake (the command was not rerun)",
            async {
                loop {
                    match self.attach_once(path, kind).await {
                        // A disconnect can take a few scheduler ticks to release its
                        // input lease. Only attachment is retried, never creation.
                        Err(error)
                            if matches!(kind, Upgrade::Exec)
                                && error.category() == Category::Conflict =>
                        {
                            tokio::time::sleep(ATTACH_RETRY_DELAY).await;
                        }
                        result => return result,
                    }
                }
            },
        )
        .await
    }

    async fn attach_once(&self, path: &str, kind: Upgrade) -> Result<Attachment> {
        let protocol = kind.protocol();
        let request = exchange::build(
            exchange::upgrade_request(self.request(Method::GET, path), protocol),
            Full::new(Bytes::new()),
        )?;
        let reply = self.exchange(request).await?;
        if !reply.delegated() {
            if reply.status() != StatusCode::SWITCHING_PROTOCOLS {
                return Err(reply.rejection().await);
            }
            return reply.upgraded(protocol).await;
        }

        let bytes = reply.delegation().await?;
        match kind {
            Upgrade::Exec => self.delegate()?.attach(self, &bytes).await,
            Upgrade::Tcp { instance, port } => {
                self.delegate()?.tcp(self, &bytes, instance, port).await
            }
        }
    }

    pub async fn upload_image(&self, path: &Path) -> Result<ContentDigest> {
        let path = path.to_owned();
        let (file, digest, length) = tokio::task::spawn_blocking(move || -> Result<_> {
            let mut file = if path.is_dir() {
                let mut file = tempfile::tempfile()?;
                pack_layout(&path, &mut file, MAX_SOURCE_BYTES)?;
                file.rewind()?;
                file
            } else {
                File::from(rustix::fs::open(
                    &path,
                    rustix::fs::OFlags::RDONLY
                        | rustix::fs::OFlags::CLOEXEC
                        | rustix::fs::OFlags::NONBLOCK
                        | rustix::fs::OFlags::NOCTTY,
                    rustix::fs::Mode::empty(),
                )?)
            };
            let length = file.metadata()?.len();
            if !file.metadata()?.is_file() || length == 0 || length > MAX_SOURCE_BYTES {
                return Err(Error::invalid(
                    "select an OCI layout directory or archive between 1 byte and 4 GiB",
                ));
            }

            let digest = ContentDigest::read(&mut file)?;
            file.rewind()?;
            Ok((file, digest, length))
        })
        .await??;
        let body =
            StreamBody::new(ReaderStream::new(tokio::fs::File::from_std(file)).map_ok(Frame::data))
                .boxed_unsync();
        self.send(Method::PUT, &route::artifact(&digest), body, length)
            .await?;
        Ok(digest)
    }

    pub fn leader_notice(&self) -> LeaderNotice {
        self.leader.clone()
    }

    pub fn new(socket: PathBuf) -> Self {
        Self {
            endpoint: Endpoint::Local {
                socket,
                expected_pid: None,
            },
            transfer: TransferId::new(),
            leader: LeaderNotice::default(),
            delegate: None,
            project: None,
            refused_by_follower: AtomicBool::new(false),
        }
    }

    pub fn for_local_process(socket: PathBuf, pid: NonZeroU32) -> Self {
        Self {
            endpoint: Endpoint::Local {
                socket,
                expected_pid: Some(pid),
            },
            transfer: TransferId::new(),
            leader: LeaderNotice::default(),
            delegate: None,
            project: None,
            refused_by_follower: AtomicBool::new(false),
        }
    }

    async fn send(&self, method: Method, path: &str, body: Body, length: u64) -> Result<Vec<u8>> {
        self.send_with_headers(method, path, body, length, HeaderMap::new())
            .await
    }

    // Sends a buffered request, and again to the next controller each time a
    // follower refuses it; request IDs make the repeats safe.
    async fn send_buffered(
        &self,
        method: Method,
        path: &str,
        bytes: Bytes,
        headers: HeaderMap,
    ) -> Result<Vec<u8>> {
        let attempts = match &self.endpoint {
            Endpoint::Https(https) => https.servers(),
            _ => 1,
        };
        let mut attempt = 1;
        loop {
            self.refused_by_follower.store(false, Ordering::Relaxed);
            let length = bytes.len() as u64;
            let body = Full::new(bytes.clone())
                .map_err(|never| match never {})
                .boxed_unsync();
            let result = self
                .send_with_headers(method.clone(), path, body, length, headers.clone())
                .await;
            if result.is_ok()
                || attempt >= attempts
                || !self.refused_by_follower.load(Ordering::Relaxed)
            {
                return result;
            }

            attempt += 1;
        }
    }

    async fn send_with_headers(
        &self,
        method: Method,
        path: &str,
        body: Body,
        length: u64,
        headers: HeaderMap,
    ) -> Result<Vec<u8>> {
        // Artifact upload and manifest publication verify bounded image data.
        // Give them the upload protocol's deadline rather than the short control
        // RPC deadline; neither a timeout nor reconnect replays the mutation.
        let image_transfer = method == Method::PUT && route::within(route::ARTIFACTS, path)
            || method == Method::POST && route::within(route::PREPARED_IMAGES, path);
        let deadline = if image_transfer {
            IMAGE_TRANSFER_TIMEOUT
        } else {
            CONTROL_TIMEOUT
        };
        let mut request = exchange::build(
            self.request(method, path)
                .header("X-Capsid-Transfer", self.transfer.to_string())
                .header(CONTENT_TYPE, "application/json")
                .header(CONTENT_LENGTH, length),
            body,
        )?;
        request.headers_mut().extend(headers);
        let delegation = with_deadline(
            deadline,
            "daemon response (the mutation outcome may be uncertain)",
            async {
                let reply = self.exchange(request).await?;
                let follower = reply
                    .response
                    .headers()
                    .get(api::FOLLOWER_HEADER)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
                if let Some(leader) = &follower {
                    self.leader.set(leader.clone());
                }

                if !reply.status().is_success() {
                    if follower.is_some()
                        && let Endpoint::Https(https) = &self.endpoint
                    {
                        let leader = reply
                            .response
                            .headers()
                            .get(api::LEADER_NODE_HEADER)
                            .and_then(|value| value.to_str().ok())
                            .and_then(|value| value.parse::<NodeId>().ok());
                        https.follow(leader);
                        self.refused_by_follower.store(true, Ordering::Relaxed);
                    }
                    return Err(reply.rejection().await);
                }

                if reply.delegated() {
                    return Ok(Err(reply.delegation().await?));
                }
                Ok(Ok(reply.body(exchange::MAX_REPLY_BYTES).await?))
            },
        )
        .await?;
        match delegation {
            Ok(bytes) => Ok(bytes.to_vec()),
            Err(delegation) => self.delegate()?.control(self, &delegation).await,
        }
    }

    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let bytes = self.get_bytes(path).await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    pub async fn get_bytes(&self, path: &str) -> Result<Vec<u8>> {
        self.send_buffered(Method::GET, path, Bytes::new(), HeaderMap::new())
            .await
    }

    pub async fn post<T: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        value: &T,
    ) -> Result<R> {
        let bytes = serde_json::to_vec(value)?;
        self.post_bytes(path, bytes).await
    }

    pub async fn put_secret(
        &self,
        name: &str,
        request: RequestId,
        expected: Option<capsid_model::SecretReference>,
        value: &[u8],
    ) -> Result<SecretMetadata> {
        let path = route::secret(route::secret_name(name)?);
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-type",
            HeaderValue::from_static("application/octet-stream"),
        );
        headers.insert(
            api::SECRET_REQUEST_HEADER,
            HeaderValue::from_str(&request.to_string()).map_err(header_error)?,
        );
        if let Some(expected) = expected {
            headers.insert(
                api::SECRET_EXPECTED_HEADER,
                HeaderValue::from_str(&expected.to_string()).map_err(header_error)?,
            );
        }

        let reply = self
            .send_buffered(Method::POST, &path, Bytes::copy_from_slice(value), headers)
            .await?;
        Ok(serde_json::from_slice(&reply)?)
    }

    async fn post_bytes<T: DeserializeOwned>(&self, path: &str, bytes: Vec<u8>) -> Result<T> {
        Ok(serde_json::from_slice(
            &self
                .send_buffered(Method::POST, path, Bytes::from(bytes), HeaderMap::new())
                .await?,
        )?)
    }

    pub async fn upload_artifact(
        &self,
        digest: &ContentDigest,
        path: &Path,
        length: u64,
    ) -> Result<()> {
        let file = tokio::fs::File::open(path).await?;
        let body = StreamBody::new(ReaderStream::new(file).map_ok(Frame::data)).boxed_unsync();
        self.send(Method::PUT, &route::artifact(digest), body, length)
            .await?;
        Ok(())
    }

    pub async fn publish_prepared_image(&self, manifest: Vec<u8>) -> Result<ContentDigest> {
        let id = ContentDigest::of(&manifest);
        let _: serde_json::Value = self
            .post_bytes(&route::prepared_image(&id), manifest)
            .await?;
        Ok(id)
    }
}

fn header_error(error: hyper::header::InvalidHeaderValue) -> Error {
    Error::internal("invalid request header").with_source(error)
}

#[cfg(test)]
mod tests;
