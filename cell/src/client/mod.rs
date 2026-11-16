mod direct;
mod egress;
mod exchange;
mod files;
pub mod ssh;
pub(crate) mod transport;

use std::{
    fs::File,
    io,
    num::{NonZeroU16, NonZeroU32},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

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

use cell_image::MAX_SOURCE_BYTES;

use crate::{
    domain::{InstanceId, RequestId, TransferId},
    error::{Category, Error, Result},
    host,
    image::{self, PreparedImage},
};

type Body = UnsyncBoxBody<Bytes, io::Error>;

const ATTACH_TIMEOUT: Duration = Duration::from_secs(5);
const ATTACH_RETRY_DELAY: Duration = Duration::from_millis(50);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);
const IMAGE_TRANSFER_TIMEOUT: Duration = Duration::from_secs(120);

pub(crate) const PEER_DATA_UPGRADE: &str = "cell-peer-data-v1";

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

pub type Attachment = Box<dyn Stream>;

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
            Self::Exec => "cell-exec-v1",
            Self::Tcp { .. } => "cell-tcp-v1",
        }
    }
}

enum Endpoint {
    Local {
        socket: PathBuf,
        expected_pid: Option<NonZeroU32>,
    },
    Ssh(ssh::Transport),
}

pub struct Client {
    endpoint: Endpoint,
    transfer: TransferId,
    leader: LeaderNotice,
}

#[derive(Clone, Default)]
pub struct LeaderNotice(Arc<Mutex<Option<String>>>);

impl LeaderNotice {
    pub fn get(&self) -> Option<String> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn set(&self, leader: String) {
        *self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(leader);
    }
}

impl Client {
    pub fn ssh(endpoint: ssh::Endpoint) -> Result<Self> {
        Ok(Self {
            endpoint: Endpoint::Ssh(ssh::Transport::create(endpoint)?),
            transfer: TransferId::new(),
            leader: LeaderNotice::default(),
        })
    }

    async fn connect(&self) -> Result<Attachment> {
        match &self.endpoint {
            Endpoint::Local {
                socket,
                expected_pid,
            } => {
                let stream = UnixStream::connect(socket).await.map_err(|error| {
                    io::Error::new(error.kind(), format!("{}: {error}", socket.display()))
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
        }
    }

    pub async fn attach_exec(&self, path: &str) -> Result<Attachment> {
        self.attach_stream(path, Upgrade::Exec).await
    }

    pub async fn attach_tcp(&self, instance: InstanceId, port: NonZeroU16) -> Result<Attachment> {
        self.attach_stream(
            &format!("/v1/instances/{instance}/tcp/{port}"),
            Upgrade::Tcp { instance, port },
        )
        .await
    }

    async fn attach_stream(&self, path: &str, kind: Upgrade) -> Result<Attachment> {
        host::with_deadline(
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
        .await?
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
            Upgrade::Exec => direct::attach(self, &bytes).await,
            Upgrade::Tcp { instance, port } => direct::tcp(self, &bytes, instance, port).await,
        }
    }

    pub async fn upload_image(&self, path: &Path) -> Result<cell_protocol::ContentDigest> {
        let path = path.to_owned();
        let (file, digest, length) = tokio::task::spawn_blocking(move || -> io::Result<_> {
            use std::io::Seek;
            let mut file = if path.is_dir() {
                let mut file = tempfile::tempfile()?;
                transport::pack_layout(&path, &mut file, MAX_SOURCE_BYTES)?;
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
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "select an OCI layout directory or archive between 1 byte and 4 GiB",
                ));
            }

            let digest = cell_protocol::ContentDigest::read(&mut file)?;
            file.rewind()?;
            Ok((file, digest, length))
        })
        .await??;
        let body =
            StreamBody::new(ReaderStream::new(tokio::fs::File::from_std(file)).map_ok(Frame::data))
                .boxed_unsync();
        self.send(
            Method::PUT,
            &format!("/v1/artifacts/{}", digest.hex()),
            body,
            length,
        )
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
        }
    }

    async fn send(&self, method: Method, path: &str, body: Body, length: u64) -> Result<Vec<u8>> {
        self.send_with_headers(method, path, body, length, HeaderMap::new())
            .await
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
        let image_transfer = method == Method::PUT && path.starts_with("/v1/artifacts/")
            || method == Method::POST && path.starts_with("/v1/images/");
        let deadline = if image_transfer {
            IMAGE_TRANSFER_TIMEOUT
        } else {
            CONTROL_TIMEOUT
        };
        let mut request = exchange::build(
            self.request(method, path)
                .header("X-Cell-Transfer", self.transfer.to_string())
                .header(CONTENT_TYPE, "application/json")
                .header(CONTENT_LENGTH, length),
            body,
        )?;
        request.headers_mut().extend(headers);
        let delegation = host::with_deadline(
            deadline,
            "daemon response (the mutation outcome may be uncertain)",
            async {
                let reply = self.exchange(request).await?;
                if let Some(leader) = reply
                    .response
                    .headers()
                    .get(crate::api::FOLLOWER_HEADER)
                    .and_then(|value| value.to_str().ok())
                {
                    self.leader.set(leader.to_owned());
                }

                if !reply.status().is_success() {
                    return Err(reply.rejection().await);
                }

                if reply.delegated() {
                    return Ok(Err(reply.delegation().await?));
                }
                Ok(Ok(reply.body(exchange::MAX_REPLY_BYTES).await?))
            },
        )
        .await??;
        match delegation {
            Ok(bytes) => Ok(bytes.to_vec()),
            Err(delegation) => direct::control(self, &delegation).await,
        }
    }

    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let body = Full::new(Bytes::new())
            .map_err(|never| match never {})
            .boxed_unsync();
        let bytes = self.send(Method::GET, path, body, 0).await?;
        Ok(serde_json::from_slice(&bytes)?)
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
        expected: Option<crate::domain::SecretReference>,
        value: &crate::secrets::Value,
    ) -> Result<crate::secrets::Metadata> {
        crate::domain::SECRET_NAME.validate(name)?;
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-type",
            HeaderValue::from_static("application/octet-stream"),
        );
        headers.insert(
            crate::secrets::REQUEST_HEADER,
            HeaderValue::from_str(&request.to_string()).map_err(header_error)?,
        );
        if let Some(expected) = expected {
            headers.insert(
                crate::secrets::EXPECTED_HEADER,
                HeaderValue::from_str(&expected.to_string()).map_err(header_error)?,
            );
        }

        let body = Full::new(Bytes::copy_from_slice(value.expose()))
            .map_err(|never| match never {})
            .boxed_unsync();
        let reply = self
            .send_with_headers(
                Method::POST,
                &format!("/v1/secrets/{name}"),
                body,
                value.expose().len() as u64,
                headers,
            )
            .await?;
        Ok(serde_json::from_slice(&reply)?)
    }

    async fn post_bytes<T: DeserializeOwned>(&self, path: &str, bytes: Vec<u8>) -> Result<T> {
        let length = bytes.len() as u64;
        let body = Full::new(Bytes::from(bytes))
            .map_err(|never| match never {})
            .boxed_unsync();
        Ok(serde_json::from_slice(
            &self.send(Method::POST, path, body, length).await?,
        )?)
    }

    pub async fn import(&self, path: &Path) -> Result<(String, PreparedImage)> {
        let image = PreparedImage::load(path)?;
        for artifact in [&image.kernel, &image.runtime, &image.application] {
            let file = tokio::fs::File::open(artifact.path()).await?;
            let body = StreamBody::new(ReaderStream::new(file).map_ok(Frame::data)).boxed_unsync();
            self.send(
                Method::PUT,
                &format!("/v1/artifacts/{}", artifact.sha256()),
                body,
                artifact.size_bytes(),
            )
            .await?;
        }

        let bytes = image.transfer_manifest()?;
        let id = image::content_id(&bytes);
        let _: serde_json::Value = self.post_bytes(&format!("/v1/images/{id}"), bytes).await?;
        Ok((id, image))
    }
}

fn header_error(error: hyper::header::InvalidHeaderValue) -> Error {
    Error::internal("invalid request header").with_source(error)
}

#[cfg(test)]
mod tests;
