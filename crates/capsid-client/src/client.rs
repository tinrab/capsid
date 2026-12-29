use std::{
    io::Seek,
    num::{NonZeroU16, NonZeroU32},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_core::{
    Category, OCTET_STREAM, io_category, len_u64, range, retry::Backoff, sync::lock,
};
use capsid_host::{
    net::{
        self,
        body::{self, Body},
    },
    with_deadline,
};
use capsid_image::{MAX_SOURCE_BYTES, pack_layout};
use capsid_model::{
    InstanceId, NodeId, RequestId, SecretName, SecretReference, TransferId,
    api::{self, SecretMetadata, route},
    bucket,
};
use capsid_protocol::{ContentDigest, guest};
use futures_util::TryStreamExt;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::{
    Method, Response, StatusCode,
    body::{Bytes, Frame, Incoming},
    header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderMap, HeaderValue, InvalidHeaderValue},
};
use rustix::fs::{self, Mode, OFlags};
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    fs::{File, OpenOptions, hard_link, remove_file},
    io::AsyncWrite,
    net::UnixStream,
    task, time,
};
use tokio_util::io::ReaderStream;
use url::form_urlencoded;
use zeroize::Zeroizing;

use crate::{
    Attachment, Connect, Delegate, Error, Query, Result,
    call::{CONTROL_TIMEOUT, Call, WAKE_TIMEOUT},
    conversion::to_u32,
    exchange::{self, Reply, header},
    https::{self, Credentials},
    ssh,
};

// How long the last connection to a session may take to let go of it.
const DETACH_TIMEOUT: Duration = Duration::from_secs(5);

// How long an attach waits for a session to be free. The command runs and
// keeps its output meanwhile, so a caller that gave up at once and tried
// again would run it twice.
const SESSION_TIMEOUT: Duration = Duration::from_mins(1);

const ATTACH_RETRY_DELAY: Duration = Duration::from_millis(50);

const MAX_ATTACH_RETRY_DELAY: Duration = Duration::from_secs(1);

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

#[derive(Clone)]
pub(crate) enum Endpoint {
    Local {
        socket: PathBuf,
        expected_pid: Option<NonZeroU32>,
    },

    Ssh(Arc<ssh::Transport>),

    Https(Arc<https::Https>),

    // The guest API of the sandbox the client runs in, which forwards each
    // request under its API path to the project API as the sandbox's workload.
    Guest {
        socket: PathBuf,
    },

    // An API in this process, which takes the bearer of the person the
    // client acts for.
    Connected {
        connector: Arc<dyn Connect>,
        token: Arc<Zeroizing<String>>,
    },
}

impl Endpoint {
    // How many controllers a request may try.
    pub(crate) fn attempts(&self) -> usize {
        match self {
            Self::Https(https) => https.attempts(),
            _ => 1,
        }
    }
}

#[derive(Clone)]
pub struct Client {
    pub(crate) endpoint: Endpoint,

    transfer: TransferId,

    leader: LeaderNotice,

    pub(crate) delegate: Option<Arc<dyn Delegate>>,

    pub(crate) project: Option<String>,
}

pub(crate) struct Buffered {
    pub(crate) bytes: Vec<u8>,

    // Where a list goes on.
    next: Option<String>,
}

impl Buffered {
    pub(crate) fn json<T: DeserializeOwned>(&self) -> Result<T> {
        Ok(serde_json::from_slice(&self.bytes)?)
    }
}

struct Refusal {
    error: Error,

    // A follower refused the request, so it can go to the next controller.
    by_follower: bool,
}

impl From<Error> for Refusal {
    fn from(error: Error) -> Self {
        Self {
            error,
            by_follower: false,
        }
    }
}

enum Answer {
    Reply { bytes: Bytes, next: Option<String> },

    Delegated(Bytes),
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

impl Client {
    fn from_endpoint(endpoint: Endpoint, project: Option<String>) -> Self {
        Self {
            endpoint,
            transfer: TransferId::new(),
            leader: LeaderNotice::default(),
            delegate: None,
            project,
        }
    }

    pub fn new(socket: PathBuf) -> Self {
        Self::from_endpoint(
            Endpoint::Local {
                socket,
                expected_pid: None,
            },
            None,
        )
    }

    pub fn for_local_process(socket: PathBuf, pid: NonZeroU32) -> Self {
        Self::from_endpoint(
            Endpoint::Local {
                socket,
                expected_pid: Some(pid),
            },
            None,
        )
    }

    pub fn ssh(endpoint: ssh::Endpoint) -> Result<Self> {
        Ok(Self::from_endpoint(
            Endpoint::Ssh(Arc::new(ssh::Transport::create(endpoint)?)),
            None,
        ))
    }

    pub fn guest(socket: PathBuf) -> Self {
        Self::from_endpoint(Endpoint::Guest { socket }, None)
    }

    pub fn connected(connector: Arc<dyn Connect>, token: String, project: Option<String>) -> Self {
        Self::from_endpoint(
            Endpoint::Connected {
                connector,
                token: Arc::new(Zeroizing::new(token)),
            },
            project,
        )
    }

    // A client of a cluster's network API, which sends the credentials' token
    // and acts in its project.
    pub fn https(credentials: &Credentials) -> Result<Self> {
        Ok(Self::from_endpoint(
            Endpoint::Https(Arc::new(https::Https::create(credentials)?)),
            credentials.project.clone(),
        ))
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

    pub fn project(&self) -> Option<&str> {
        self.project.as_deref()
    }

    pub fn lists_all_projects(&self) -> bool {
        self.project.as_deref() == Some(api::ALL_PROJECTS)
    }

    pub(crate) fn delegate(&self) -> Result<&dyn Delegate> {
        self.delegate.as_deref().ok_or_else(|| {
            Error::internal("daemon delegated an operation this client did not accept")
        })
    }

    pub(crate) async fn connect(&self) -> Result<Attachment> {
        match &self.endpoint {
            Endpoint::Local {
                socket,
                expected_pid,
            } => {
                let stream = unix(socket).await?;
                if let Some(expected) = expected_pid {
                    let actual = stream
                        .peer_cred()?
                        .pid()
                        .map(|pid| to_u32(pid, "socket peer PID"))
                        .transpose()?;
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
            Endpoint::Guest { socket } => Ok(Box::new(unix(socket).await?)),
            Endpoint::Connected { connector, .. } => connector.connect().await,
        }
    }

    // Where a request goes: the guest API takes the API's routes under a
    // prefix of its own.
    pub(crate) fn uri(&self, path: &str) -> String {
        match &self.endpoint {
            Endpoint::Guest { .. } => {
                let route = path.strip_prefix(guest::PATH_PREFIX).unwrap_or(path);
                format!("{}{}{route}", guest::PATH_PREFIX, guest::API_PATH)
            }
            _ => path.to_owned(),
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
        let deadline = match kind {
            Upgrade::Exec => SESSION_TIMEOUT + CONTROL_TIMEOUT,
            Upgrade::Tcp { .. } => WAKE_TIMEOUT,
        };
        with_deadline(
            deadline,
            "attachment handshake (the command was not rerun)",
            async {
                let started = Instant::now();
                let mut backoff = Backoff::new(ATTACH_RETRY_DELAY, MAX_ATTACH_RETRY_DELAY);
                loop {
                    match self.attach_once(path, kind).await {
                        // Only attachment is retried, never creation.
                        Err(error)
                            if matches!(kind, Upgrade::Exec)
                                && started.elapsed() < attach_patience(&error) =>
                        {
                            time::sleep(backoff.next()).await;
                        }
                        result => return result,
                    }
                }
            },
        )
        .await?
    }

    async fn attach_once(&self, path: &str, kind: Upgrade) -> Result<Attachment> {
        let protocol = kind.protocol();
        let request = exchange::build(
            net::upgrade_request(self.request(Method::GET, path), protocol),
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
        let (file, digest, length) = task::spawn_blocking(move || -> Result<_> {
            let mut file = if path.is_dir() {
                let mut file = tempfile::tempfile()?;
                pack_layout(&path, &mut file, MAX_SOURCE_BYTES)?;
                file.rewind()?;
                file
            } else {
                fs::open(
                    &path,
                    OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY,
                    Mode::empty(),
                )?
                .into()
            };
            let metadata = file.metadata()?;
            let length = metadata.len();
            if !metadata.is_file() {
                return Err(Error::invalid(
                    "select an OCI layout directory or an archive file",
                ));
            }

            range::check("archive size in bytes", length, 1..=MAX_SOURCE_BYTES)?;
            let digest = ContentDigest::read(&mut file)?;
            file.rewind()?;
            Ok((file, digest, length))
        })
        .await??;
        self.send_file(
            &Call::new(Method::PUT, &route::artifact(&digest)),
            File::from_std(file),
            length,
        )
        .await?;
        Ok(digest)
    }

    // Streams an image's source archive, an OCI layout tar, into a new file
    // at `destination`, and returns its digest.
    pub async fn export_image(&self, name: &str, destination: &Path) -> Result<ContentDigest> {
        let partial = PathBuf::from(format!("{}.partial", destination.display()));
        let result = self.receive_archive(name, &partial).await;
        let digest = match result {
            Ok(digest) => digest,
            Err(error) => {
                let _ = remove_file(&partial).await;
                return Err(error);
            }
        };
        // A link fails rather than replace a file that is already there.
        let linked = hard_link(&partial, destination).await;
        remove_file(&partial).await?;
        linked?;
        Ok(digest)
    }

    async fn receive_archive(&self, name: &str, partial: &Path) -> Result<ContentDigest> {
        let reply = self
            .open(
                &route::image_archive(name),
                HeaderMap::new(),
                CONTROL_TIMEOUT,
                "image export",
            )
            .await?;
        let expected: ContentDigest = reply.parsed(api::ARCHIVE_DIGEST_HEADER)?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(partial)
            .await?;
        let copied = reply.copy_to("image export", &mut file).await?;
        file.sync_all().await?;
        if copied.digest() != expected {
            return Err(Error::conflict(
                "the exported archive differs from its digest",
            ));
        }
        Ok(expected)
    }

    pub fn leader_notice(&self) -> LeaderNotice {
        self.leader.clone()
    }

    // Moves to the leading controller before a request that cannot be sent
    // twice, such as one that streams its body.
    pub(crate) async fn seek_leader(&self) -> Result<()> {
        let Endpoint::Https(https) = &self.endpoint else {
            return Ok(());
        };
        for _ in 1..https.attempts() {
            let request = exchange::build(
                self.request(Method::GET, route::HEALTH),
                Full::new(Bytes::new()),
            )?;
            let reply =
                with_deadline(CONTROL_TIMEOUT, "daemon health", self.exchange(request)).await??;
            if reply.header(api::FOLLOWER_HEADER).is_none() {
                break;
            }

            https.follow(leader_node(&reply.response));
        }
        Ok(())
    }

    // Starts a GET whose body the caller copies out of the reply.
    pub(crate) async fn open(
        &self,
        path: &str,
        headers: HeaderMap,
        timeout: Duration,
        what: &str,
    ) -> Result<Reply> {
        self.seek_leader().await?;
        let mut request =
            exchange::build(self.request(Method::GET, path), Full::new(Bytes::new()))?;
        request.headers_mut().extend(headers);
        let reply =
            with_deadline(timeout, &format!("{what} response"), self.exchange(request)).await??;
        if !reply.status().is_success() && reply.status() != StatusCode::NOT_MODIFIED {
            return Err(reply.rejection().await);
        }
        Ok(reply)
    }

    // Sends a buffered request, and again to the next controller each time a
    // follower refuses it; request IDs make the repeats safe.
    pub(crate) async fn send_buffered(
        &self,
        call: &Call<'_>,
        bytes: impl Into<Bytes>,
    ) -> Result<Buffered> {
        let bytes = bytes.into();
        let length = len_u64(bytes.len());
        let mut attempts = self.endpoint.attempts();
        loop {
            attempts = attempts.saturating_sub(1);
            match self
                .send_once(call, body::full(bytes.clone()), length)
                .await
            {
                Err(refusal) if refusal.by_follower && attempts > 0 => {}
                sent => return sent.map_err(|refusal| refusal.error),
            }
        }
    }

    // Streams a file, which can't be sent twice, to the leading controller.
    pub(crate) async fn send_file(
        &self,
        call: &Call<'_>,
        file: File,
        length: u64,
    ) -> Result<Buffered> {
        self.seek_leader().await?;
        let body = StreamBody::new(ReaderStream::new(file).map_ok(Frame::data)).boxed_unsync();
        self.send_once(call, body, length)
            .await
            .map_err(|refusal| refusal.error)
    }

    async fn send_once(
        &self,
        call: &Call<'_>,
        body: Body,
        length: u64,
    ) -> Result<Buffered, Refusal> {
        let mut request = exchange::build(
            self.request(call.method.clone(), call.path)
                .header(api::TRANSFER_HEADER, self.transfer.to_string())
                .header(CONTENT_TYPE, "application/json")
                .header(CONTENT_LENGTH, length),
            body,
        )?;
        request.headers_mut().extend(call.headers.clone());
        let answer = with_deadline(
            call.timeout,
            "daemon response (the mutation outcome may be uncertain)",
            async {
                let reply = self.exchange(request).await?;
                let leader = reply.header(api::FOLLOWER_HEADER).map(str::to_owned);
                let by_follower = leader.is_some();
                if let Some(leader) = leader {
                    self.leader.set(leader);
                }

                if !reply.status().is_success() {
                    if by_follower && let Endpoint::Https(https) = &self.endpoint {
                        https.follow(leader_node(&reply.response));
                    }
                    return Err(Refusal {
                        error: reply.rejection().await,
                        by_follower,
                    });
                }

                if reply.delegated() {
                    return Ok(Answer::Delegated(reply.delegation().await?));
                }

                let next = reply.header(api::NEXT_HEADER).map(str::to_owned);
                Ok(Answer::Reply {
                    bytes: reply.body(exchange::MAX_REPLY_BYTES).await?,
                    next,
                })
            },
        )
        .await
        .map_err(Error::from)??;
        match answer {
            Answer::Reply { bytes, next } => Ok(Buffered {
                bytes: bytes.to_vec(),
                next,
            }),
            Answer::Delegated(delegation) => Ok(Buffered {
                bytes: self.delegate()?.control(self, &delegation).await?,
                next: None,
            }),
        }
    }

    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.send_buffered(&Call::new(Method::GET, path), Bytes::new())
            .await?
            .json()
    }

    // `None` when the daemon answers that there is no such record.
    pub async fn find<T: DeserializeOwned>(&self, path: &str) -> Result<Option<T>> {
        match self.get(path).await {
            Ok(value) => Ok(Some(value)),
            Err(error) if error.is_not_found() => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub async fn get_bytes(&self, path: &str) -> Result<Vec<u8>> {
        Ok(self
            .send_buffered(&Call::new(Method::GET, path), Bytes::new())
            .await?
            .bytes)
    }

    pub async fn delete<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.send_buffered(&Call::new(Method::DELETE, path), Bytes::new())
            .await?
            .json()
    }

    // Streams the body of a GET into `sink`; a 304 has no body.
    pub async fn download(
        &self,
        path: &str,
        headers: HeaderMap,
        sink: &mut (impl AsyncWrite + Unpin),
    ) -> Result<StatusCode> {
        let reply = self
            .open(path, headers, CONTROL_TIMEOUT, "download")
            .await?;
        let status = reply.status();
        reply.copy_to("download", sink).await?;
        Ok(status)
    }

    // Every record of a list that comes in pages.
    pub async fn list<T: DeserializeOwned>(&self, path: &str) -> Result<Vec<T>> {
        let mut records = Vec::new();
        let mut page = path.to_owned();
        loop {
            let reply = self
                .send_buffered(&Call::new(Method::GET, &page), Bytes::new())
                .await?;
            records.extend(reply.json::<Vec<T>>()?);
            let Some(next) = reply.next else {
                return Ok(records);
            };
            page = Query::new(path).with("after", next).into_path();
        }
    }

    pub async fn post<T: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        value: &T,
    ) -> Result<R> {
        let bytes = serde_json::to_vec(value)?;
        self.post_bytes(path, bytes).await
    }

    // A POST that has nothing to answer.
    pub async fn notify<T: Serialize>(&self, path: &str, value: &T) -> Result<()> {
        let bytes = serde_json::to_vec(value)?;
        self.send_buffered(&Call::new(Method::POST, path), bytes)
            .await?;
        Ok(())
    }

    // Writes an object of `bytes` that a worker has every piece of; the
    // answer waits until a majority of its holders have them.
    pub async fn put_object<T: DeserializeOwned>(
        &self,
        path: &str,
        body: Vec<u8>,
        bytes: u64,
    ) -> Result<T> {
        let timeout = bucket::majority_wait(bytes) + CONTROL_TIMEOUT;
        self.send_buffered(&Call::new(Method::PUT, path).within(timeout), body)
            .await?
            .json()
    }

    pub async fn put_bytes<T: DeserializeOwned>(&self, path: &str, bytes: Vec<u8>) -> Result<T> {
        self.send_buffered(&Call::new(Method::PUT, path), bytes)
            .await?
            .json()
    }

    pub async fn put_secret(
        &self,
        name: &SecretName,
        request: RequestId,
        expected: Option<SecretReference>,
        value: &[u8],
    ) -> Result<SecretMetadata> {
        let path = route::secret(name);
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(OCTET_STREAM));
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

        self.send_buffered(
            &Call::new(Method::PUT, &path).with_headers(headers),
            value.to_vec(),
        )
        .await?
        .json()
    }

    // A POST of a form, such as a request to the OAuth token endpoint.
    pub async fn post_form<R: DeserializeOwned>(
        &self,
        path: &str,
        fields: &[(&str, &str)],
    ) -> Result<R> {
        let body = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(fields)
            .finish();
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        self.send_buffered(&Call::new(Method::POST, path).with_headers(headers), body)
            .await?
            .json()
    }

    // A POST to a route whose path names everything it acts on.
    pub async fn post_empty<R: DeserializeOwned>(&self, path: &str) -> Result<R> {
        self.post_bytes(path, Vec::new()).await
    }

    // A bodyless POST whose reply is bytes rather than JSON, such as a
    // snapshot file.
    pub async fn post_empty_for_bytes(&self, path: &str) -> Result<Vec<u8>> {
        Ok(self
            .send_buffered(&Call::new(Method::POST, path), Bytes::new())
            .await?
            .bytes)
    }

    async fn post_bytes<T: DeserializeOwned>(&self, path: &str, bytes: Vec<u8>) -> Result<T> {
        self.send_buffered(&Call::new(Method::POST, path), bytes)
            .await?
            .json()
    }
}

// How long an attach that failed with `error` is tried again.
fn attach_patience(error: &Error) -> Duration {
    match error.category() {
        Category::Conflict => DETACH_TIMEOUT,
        Category::Busy | Category::QuotaExceeded => SESSION_TIMEOUT,
        _ => Duration::ZERO,
    }
}

async fn unix(socket: &Path) -> Result<UnixStream> {
    UnixStream::connect(socket).await.map_err(|error| {
        Error::failure(
            io_category(&error),
            format!("connect to {}", socket.display()),
        )
        .with_source(error)
    })
}

// The leader that a follower's response names.
pub(crate) fn leader_node(response: &Response<Incoming>) -> Option<NodeId> {
    header(response, api::LEADER_NODE_HEADER)?.parse().ok()
}

pub(crate) fn header_error(error: InvalidHeaderValue) -> Error {
    Error::internal("invalid request header").with_source(error)
}
