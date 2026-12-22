use std::{
    io::{self, Seek},
    num::{NonZeroU16, NonZeroU32},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::{Category, io_category, len_u64, sync::lock};
use capsid_host::{net, with_deadline};
use capsid_image::{MAX_SOURCE_BYTES, pack_layout};
use capsid_model::{
    InstanceId, NodeId, RequestId, SecretName, SecretReference, TransferId, WAKE_WAIT_MS,
    api::{self, SecretMetadata, route},
    bucket,
    durable::MAX_READY_TIMEOUT_MS,
    function::MAX_WAIT_MS,
    ledger,
};
use capsid_protocol::{ContentDigest, Hasher, copy, guest};
use futures_util::TryStreamExt;
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    Method, StatusCode,
    body::{Bytes, Frame},
    header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderMap, HeaderValue, InvalidHeaderValue},
};
use rustix::fs::{self, Mode, OFlags};
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    fs::{File, OpenOptions, hard_link, remove_file},
    io::{AsyncWrite, AsyncWriteExt},
    net::UnixStream,
    task, time,
};
use tokio_util::io::ReaderStream;
use url::form_urlencoded;
use zeroize::Zeroizing;

use crate::{
    Attachment, Connect, Delegate, Error, Query, Result,
    conversion::to_u32,
    exchange::{self, Reply},
    https::{self, Credentials},
    ssh,
};

pub(crate) type Body = UnsyncBoxBody<Bytes, io::Error>;

const ATTACH_TIMEOUT: Duration = Duration::from_secs(5);

const ATTACH_RETRY_DELAY: Duration = Duration::from_millis(50);

pub(crate) const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);

// The daemon holds a call to a sleeping sandbox until that is awake.
pub(crate) const WAKE_TIMEOUT: Duration =
    Duration::from_millis(WAKE_WAIT_MS).saturating_add(CONTROL_TIMEOUT);

const IMAGE_TRANSFER_TIMEOUT: Duration = Duration::from_secs(120);

// A commit reads the sandbox's layer and packs the image before it answers,
// and a push uploads every layer.
const COMMIT_TIMEOUT: Duration = copy::LAYER_DEADLINE.saturating_add(Duration::from_secs(300));

// How long a streamed body, such as an export or a ledger snapshot, may go
// without a chunk.
pub(crate) const BODY_STALL_TIMEOUT: Duration = Duration::from_secs(60);

// A ledger snapshot, or a fork's copy, moves in parts, each held by a
// majority of the replicas before the next.
pub(crate) const LEDGER_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(600);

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

pub(crate) struct Sent {
    pub(crate) result: Result<Buffered>,

    // A follower refused the request, so it can go to the next controller.
    refused_by_follower: bool,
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
            Upgrade::Exec => ATTACH_TIMEOUT,
            Upgrade::Tcp { .. } => WAKE_TIMEOUT,
        };
        with_deadline(
            deadline,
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
                            time::sleep(ATTACH_RETRY_DELAY).await;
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
            if !metadata.is_file() || length == 0 || length > MAX_SOURCE_BYTES {
                return Err(Error::invalid(format!(
                    "select an OCI layout directory or archive between 1 byte and {} MiB",
                    MAX_SOURCE_BYTES / (1024 * 1024)
                )));
            }

            let digest = ContentDigest::read(&mut file)?;
            file.rewind()?;
            Ok((file, digest, length))
        })
        .await??;
        self.seek_leader().await?;
        let body = StreamBody::new(ReaderStream::new(File::from_std(file)).map_ok(Frame::data))
            .boxed_unsync();
        self.send(Method::PUT, &route::artifact(&digest), body, length)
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
        self.seek_leader().await?;
        let request = exchange::build(
            self.request(Method::GET, &route::image_archive(name)),
            Full::new(Bytes::new()),
        )?;
        let reply = with_deadline(CONTROL_TIMEOUT, "image export response", async {
            self.exchange(request).await
        })
        .await??;
        if !reply.status().is_success() {
            return Err(reply.rejection().await);
        }

        let expected: ContentDigest = reply
            .response
            .headers()
            .get(api::ARCHIVE_DIGEST_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| Error::internal("an image export has no archive digest"))?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(partial)
            .await?;
        let mut hasher = Hasher::default();
        let mut body = reply.response.into_body();
        while let Some(frame) =
            with_deadline(BODY_STALL_TIMEOUT, "image export body", body.frame()).await?
        {
            let frame = frame
                .map_err(|error| Error::internal("image export body failed").with_source(error))?;
            if let Ok(data) = frame.into_data() {
                hasher.update(&data);
                file.write_all(&data).await?;
            }
        }

        file.sync_all().await?;
        if hasher.digest() != expected {
            return Err(Error::conflict(
                "the exported archive differs from its digest",
            ));
        }
        Ok(expected)
    }

    pub fn leader_notice(&self) -> LeaderNotice {
        self.leader.clone()
    }

    pub(crate) async fn send(
        &self,
        method: Method,
        path: &str,
        body: Body,
        length: u64,
    ) -> Result<Vec<u8>> {
        self.send_with_headers(method, path, body, length, HeaderMap::new(), None)
            .await
            .result
            .map(|reply| reply.bytes)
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
            if !reply.response.headers().contains_key(api::FOLLOWER_HEADER) {
                break;
            }

            https.follow(leader_node(&reply));
        }
        Ok(())
    }

    // Sends a buffered request, and again to the next controller each time a
    // follower refuses it; request IDs make the repeats safe.
    pub(crate) async fn send_buffered(
        &self,
        method: Method,
        path: &str,
        bytes: Bytes,
        headers: HeaderMap,
    ) -> Result<Buffered> {
        self.send_buffered_within(method, path, bytes, headers, None)
            .await
    }

    // As `send_buffered`, with a deadline for the answer in place of the one
    // the route implies.
    async fn send_buffered_within(
        &self,
        method: Method,
        path: &str,
        bytes: Bytes,
        headers: HeaderMap,
        deadline: Option<Duration>,
    ) -> Result<Buffered> {
        let attempts = match &self.endpoint {
            Endpoint::Https(https) => https.attempts(),
            _ => 1,
        };
        let mut attempt = 1;
        loop {
            let length = len_u64(bytes.len());
            let body = Full::new(bytes.clone())
                .map_err(|never| match never {})
                .boxed_unsync();
            let sent = self
                .send_with_headers(
                    method.clone(),
                    path,
                    body,
                    length,
                    headers.clone(),
                    deadline,
                )
                .await;
            if sent.result.is_ok() || attempt >= attempts || !sent.refused_by_follower {
                return sent.result;
            }

            attempt += 1;
        }
    }

    pub(crate) async fn send_with_headers(
        &self,
        method: Method,
        path: &str,
        body: Body,
        length: u64,
        headers: HeaderMap,
        deadline: Option<Duration>,
    ) -> Sent {
        let mut refused_by_follower = false;
        let result = self
            .exchange_with_headers(
                method,
                path,
                body,
                length,
                headers,
                deadline,
                &mut refused_by_follower,
            )
            .await;
        Sent {
            result,
            refused_by_follower,
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the request's parts, its deadline, and the follower flag the retry reads"
    )]
    async fn exchange_with_headers(
        &self,
        method: Method,
        path: &str,
        body: Body,
        length: u64,
        headers: HeaderMap,
        deadline: Option<Duration>,
        refused_by_follower: &mut bool,
    ) -> Result<Buffered> {
        // An artifact upload verifies bounded image data. Give it the upload
        // protocol's deadline rather than the short control RPC deadline;
        // neither a timeout nor reconnect replays the mutation.
        let image_transfer = method == Method::PUT && route::within(route::ARTIFACTS, path);
        let commit = method == Method::POST
            && (route::within(route::INSTANCES, path) && path.ends_with("/commit")
                || path == route::IMAGE_PUSHES
                || path == route::BUNDLE_PUSHES
                || path == route::BUNDLE_PULLS
                || path == route::SCRIPT_PUSHES
                || path == route::SCRIPT_PULLS);
        let wakes = method == Method::POST && route::within(route::INSTANCES, path);
        let activation = route::within(route::DURABLE_CLASSES, path) && path.ends_with("/activate");
        let waits = route::within(route::FUNCTIONS, path) && path.ends_with("/answers");
        let ledger_snapshot = route::within(route::LEDGERS, path)
            && (path.contains("/snapshots/") || path.ends_with("/fork"));
        let ledger_wait = method == Method::GET
            && route::within(route::LEDGERS, path)
            && path.contains("/entries");
        let deadline = if let Some(deadline) = deadline {
            deadline
        } else if commit {
            COMMIT_TIMEOUT
        } else if wakes {
            WAKE_TIMEOUT
        } else if activation {
            // The daemon answers within the class's own ready timeout.
            Duration::from_millis(MAX_READY_TIMEOUT_MS) + CONTROL_TIMEOUT
        } else if waits {
            Duration::from_millis(MAX_WAIT_MS) + CONTROL_TIMEOUT
        } else if ledger_snapshot {
            LEDGER_SNAPSHOT_TIMEOUT
        } else if ledger_wait {
            Duration::from_millis(ledger::MAX_WAIT_MS) + CONTROL_TIMEOUT
        } else if image_transfer {
            IMAGE_TRANSFER_TIMEOUT
        } else {
            CONTROL_TIMEOUT
        };
        let mut request = exchange::build(
            self.request(method, path)
                .header(api::TRANSFER_HEADER, self.transfer.to_string())
                .header(CONTENT_TYPE, "application/json")
                .header(CONTENT_LENGTH, length),
            body,
        )?;
        request.headers_mut().extend(headers);
        let answer = with_deadline(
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
                        https.follow(leader_node(&reply));
                        *refused_by_follower = true;
                    }
                    return Err(reply.rejection().await);
                }

                if reply.delegated() {
                    return Ok(Answer::Delegated(reply.delegation().await?));
                }

                let next = reply
                    .response
                    .headers()
                    .get(api::NEXT_HEADER)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
                Ok(Answer::Reply {
                    bytes: reply.body(exchange::MAX_REPLY_BYTES).await?,
                    next,
                })
            },
        )
        .await??;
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
        let bytes = self.get_bytes(path).await?;
        Ok(serde_json::from_slice(&bytes)?)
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
            .send_buffered(Method::GET, path, Bytes::new(), HeaderMap::new())
            .await?
            .bytes)
    }

    pub async fn delete<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let bytes = self
            .send_buffered(Method::DELETE, path, Bytes::new(), HeaderMap::new())
            .await?
            .bytes;
        Ok(serde_json::from_slice(&bytes)?)
    }

    // Streams the body of a GET into `sink`; a 304 has no body.
    pub async fn download(
        &self,
        path: &str,
        headers: HeaderMap,
        sink: &mut (impl AsyncWrite + Unpin),
    ) -> Result<StatusCode> {
        self.seek_leader().await?;
        let mut request =
            exchange::build(self.request(Method::GET, path), Full::new(Bytes::new()))?;
        request.headers_mut().extend(headers);
        let reply = with_deadline(CONTROL_TIMEOUT, "download response", async {
            self.exchange(request).await
        })
        .await??;
        let status = reply.status();
        if !status.is_success() && status != StatusCode::NOT_MODIFIED {
            return Err(reply.rejection().await);
        }

        let mut body = reply.response.into_body();
        while let Some(frame) =
            with_deadline(BODY_STALL_TIMEOUT, "download body", body.frame()).await?
        {
            let frame = frame
                .map_err(|error| Error::internal("download body failed").with_source(error))?;
            if let Ok(data) = frame.into_data() {
                sink.write_all(&data).await?;
            }
        }

        sink.flush().await?;
        Ok(status)
    }

    // Every record of a list that comes in pages.
    pub async fn list<T: DeserializeOwned>(&self, path: &str) -> Result<Vec<T>> {
        let mut records = Vec::new();
        let mut page = path.to_owned();
        loop {
            let reply = self
                .send_buffered(Method::GET, &page, Bytes::new(), HeaderMap::new())
                .await?;
            records.extend(serde_json::from_slice::<Vec<T>>(&reply.bytes)?);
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

    // Writes an object of `bytes` whose pieces its first holder has; the
    // answer waits until a majority of its holders have them.
    pub async fn put_object<T: DeserializeOwned>(
        &self,
        path: &str,
        body: Vec<u8>,
        bytes: u64,
    ) -> Result<T> {
        let deadline = bucket::majority_wait(bytes) + CONTROL_TIMEOUT;
        Ok(serde_json::from_slice(
            &self
                .send_buffered_within(
                    Method::PUT,
                    path,
                    Bytes::from(body),
                    HeaderMap::new(),
                    Some(deadline),
                )
                .await?
                .bytes,
        )?)
    }

    pub async fn put_bytes<T: DeserializeOwned>(&self, path: &str, bytes: Vec<u8>) -> Result<T> {
        Ok(serde_json::from_slice(
            &self
                .send_buffered(Method::PUT, path, Bytes::from(bytes), HeaderMap::new())
                .await?
                .bytes,
        )?)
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
        headers.insert(
            CONTENT_TYPE,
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
        Ok(serde_json::from_slice(&reply.bytes)?)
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
        let reply = self
            .send_buffered(Method::POST, path, Bytes::from(body), headers)
            .await?;
        Ok(serde_json::from_slice(&reply.bytes)?)
    }

    // A POST to a route whose path names everything it acts on.
    pub async fn post_empty<R: DeserializeOwned>(&self, path: &str) -> Result<R> {
        self.post_bytes(path, Vec::new()).await
    }

    // A bodyless POST whose reply is bytes rather than JSON, such as a
    // snapshot file.
    pub async fn post_empty_for_bytes(&self, path: &str) -> Result<Vec<u8>> {
        Ok(self
            .send_buffered(Method::POST, path, Bytes::new(), HeaderMap::new())
            .await?
            .bytes)
    }

    async fn post_bytes<T: DeserializeOwned>(&self, path: &str, bytes: Vec<u8>) -> Result<T> {
        Ok(serde_json::from_slice(
            &self
                .send_buffered(Method::POST, path, Bytes::from(bytes), HeaderMap::new())
                .await?
                .bytes,
        )?)
    }

    pub async fn upload_artifact(
        &self,
        digest: &ContentDigest,
        path: &Path,
        length: u64,
    ) -> Result<()> {
        let file = File::open(path).await?;
        self.seek_leader().await?;
        let body = StreamBody::new(ReaderStream::new(file).map_ok(Frame::data)).boxed_unsync();
        self.send(Method::PUT, &route::artifact(digest), body, length)
            .await?;
        Ok(())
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

fn leader_node(reply: &Reply) -> Option<NodeId> {
    reply
        .response
        .headers()
        .get(api::LEADER_NODE_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
}

pub(crate) fn header_error(error: InvalidHeaderValue) -> Error {
    Error::internal("invalid request header").with_source(error)
}
