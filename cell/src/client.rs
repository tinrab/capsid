//! HTTP client independent of worker state paths and host privilege.

use std::{
    io,
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    body::Bytes,
    http::{Method, Request},
};
use futures_util::TryStreamExt;
use http_body_util::{BodyExt, Full, Limited, StreamBody, combinators::UnsyncBoxBody};
use hyper::{body::Frame, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::UnixStream;
use tokio_util::io::ReaderStream;

use cell_image::builder::MAX_SOURCE_BYTES;

use crate::{
    domain::TransferId,
    image::{self, PreparedImage},
};

mod direct;
#[cfg(target_os = "linux")]
mod egress;
mod files;
pub mod ssh;
pub(crate) mod transport;

#[cfg(test)]
mod tests;

type Body = UnsyncBoxBody<Bytes, io::Error>;

pub(crate) const PEER_DATA_UPGRADE: &str = "cell-peer-data-v1";

/// Byte stream for a local or delegated guest attachment.
pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
/// Attachment transport independent of its local HTTP or end-to-end TLS route.
pub type Attachment = Box<dyn Stream>;

#[derive(Clone, Copy)]
enum Upgrade {
    Exec,
    Tcp {
        instance: crate::domain::InstanceId,
        port: std::num::NonZeroU16,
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

/// One explicitly selected daemon endpoint. Failures never change targets.
pub struct Client {
    endpoint: Endpoint,
    transfer: TransferId,
    leader: LeaderNotice,
}

/// Set when a reply came from a controller that does not lead: its reads may
/// be stale, and it refuses changes. Holds the leader's address, if known.
#[derive(Clone, Default)]
pub struct LeaderNotice(Arc<Mutex<Option<String>>>);

impl LeaderNotice {
    /// The leader's address, or an empty string when it is unknown, if any
    /// reply came from a follower.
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
    /// Select one SSH server without requiring a local daemon or virtualization.
    pub fn ssh(endpoint: ssh::Endpoint) -> io::Result<Self> {
        Ok(Self {
            endpoint: Endpoint::Ssh(ssh::Transport::new(endpoint)?),
            transfer: TransferId::new(),
            leader: LeaderNotice::default(),
        })
    }

    async fn connect(&self) -> io::Result<Attachment> {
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
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            format!(
                                "socket {} belongs to process {}, not selected service process {}; check the selected service and socket",
                                socket.display(),
                                actual,
                                expected
                            ),
                        ));
                    }
                }
                Ok(Box::new(stream))
            }
            Endpoint::Ssh(transport) => Ok(Box::new(transport.connect()?)),
        }
    }
    /// Attach to an existing exec using a bounded, versioned HTTP upgrade.
    /// Connection failure never repeats command creation or changes endpoints.
    pub async fn attach_exec(&self, path: &str) -> io::Result<Attachment> {
        self.attach_stream(path, Upgrade::Exec).await
    }

    /// Open one attempt-checked connection to a declared guest loopback port.
    /// A failed connection is never replayed.
    pub async fn attach_tcp(
        &self,
        instance: crate::domain::InstanceId,
        port: std::num::NonZeroU16,
    ) -> io::Result<Attachment> {
        self.attach_stream(
            &format!("/v1/instances/{instance}/tcp/{port}"),
            Upgrade::Tcp { instance, port },
        )
        .await
    }

    async fn attach_stream(&self, path: &str, kind: Upgrade) -> io::Result<Attachment> {
        let protocol = kind.protocol();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let stream = self.connect().await?;
                let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(io::Error::other)?;
                tokio::spawn(async move {
                    let _ = connection.with_upgrades().await;
                });
                let request = Request::builder()
                    .method(Method::GET)
                    .uri(path)
                    .header("Host", "cell")
                    .header(crate::api::VERSION_HEADER, crate::api::VERSION)
                    .header("Connection", "upgrade")
                    .header("Upgrade", protocol)
                    .header(crate::cluster::attachments::direct::HEADER, "1")
                    .body(Full::new(Bytes::new()))
                    .map_err(io::Error::other)?;
                let mut response = sender
                    .send_request(request)
                    .await
                    .map_err(io::Error::other)?;
                if response
                    .headers()
                    .get(crate::cluster::attachments::direct::HEADER)
                    .is_some_and(|v| v == "1")
                {
                    if response.status() != axum::http::StatusCode::ACCEPTED {
                        return Err(io::Error::other(
                            "unsupported delegated attachment response",
                        ));
                    }
                    let bytes = Limited::new(response.into_body(), 64 * 1024)
                        .collect()
                        .await
                        .map_err(io::Error::other)?
                        .to_bytes();
                    let result = match kind {
                        Upgrade::Exec => direct::attach(self, &bytes).await,
                        Upgrade::Tcp { instance, port } => {
                            direct::tcp(self, &bytes, instance, port).await
                        }
                    };
                    match result {
                        Err(error)
                            if matches!(kind, Upgrade::Exec)
                                && error.kind() == io::ErrorKind::AlreadyExists =>
                        {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                        result => return result,
                    }
                }
                if response.status() != axum::http::StatusCode::SWITCHING_PROTOCOLS {
                    let status = response.status();
                    let body = Limited::new(response.into_body(), 64 * 1024)
                        .collect()
                        .await
                        .map_err(io::Error::other)?
                        .to_bytes();
                    // A disconnect can take a few scheduler ticks to release its
                    // input lease. Only attachment is retried, never creation.
                    if matches!(kind, Upgrade::Exec) && status == axum::http::StatusCode::CONFLICT {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                    return Err(crate::error::BoundaryError::response(
                        status.as_u16(),
                        &body,
                    ));
                }
                if response
                    .headers()
                    .get("upgrade")
                    .is_none_or(|value| value != protocol)
                {
                    return Err(io::Error::other(
                        "daemon selected an unsupported streaming protocol",
                    ));
                }
                return Ok(Box::new(TokioIo::new(
                    hyper::upgrade::on(&mut response)
                        .await
                        .map_err(io::Error::other)?,
                )) as Attachment);
            }
        })
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "attachment handshake timed out; command was not rerun",
            )
        })?
    }

    /// Upload an OCI layout or opaque archive without interpreting filesystem layers.
    pub async fn upload_image(&self, path: &Path) -> io::Result<cell_image::ContentDigest> {
        let path = path.to_owned();
        let (file, digest, length) = tokio::task::spawn_blocking(move || -> io::Result<_> {
            use std::io::Seek;
            let mut file = if path.is_dir() {
                let mut file = tempfile::tempfile()?;
                transport::pack_layout(&path, &mut file, MAX_SOURCE_BYTES)?;
                file.rewind()?;
                file
            } else {
                std::fs::File::from(rustix::fs::open(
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
                return Err(io::Error::other(
                    "select an OCI layout directory or archive between 1 byte and 4 GiB",
                ));
            }
            let digest = cell_image::ContentDigest::read(&mut file)?;
            file.rewind()?;
            Ok((file, digest, length))
        })
        .await
        .map_err(io::Error::other)??;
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

    /// Whether a reply came from a controller that does not lead.
    pub fn leader_notice(&self) -> LeaderNotice {
        self.leader.clone()
    }

    /// Select a protected Unix socket.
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

    /// Bind every Unix connection to one process before sending any HTTP bytes.
    /// The caller obtains the expected PID from its service manager.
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

    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Body,
        length: u64,
    ) -> io::Result<Vec<u8>> {
        self.send_with_headers(method, path, body, length, axum::http::HeaderMap::new())
            .await
    }

    async fn send_with_headers(
        &self,
        method: Method,
        path: &str,
        body: Body,
        length: u64,
        headers: axum::http::HeaderMap,
    ) -> io::Result<Vec<u8>> {
        // Artifact upload and manifest publication verify bounded image data.
        // Give them the upload protocol's deadline rather than the short control
        // RPC deadline; neither a timeout nor reconnect replays the mutation.
        let image_transfer = method == Method::PUT && path.starts_with("/v1/artifacts/")
            || method == Method::POST && path.starts_with("/v1/images/");
        let deadline = Duration::from_secs(if image_transfer { 120 } else { 30 });
        tokio::time::timeout(deadline, async {
            let stream = self.connect().await?;
            let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
                .await
                .map_err(io::Error::other)?;
            let operation = async {
                let mut request = Request::builder()
                    .method(method)
                    .uri(path)
                    .header("Host", "cell")
                    .header(crate::api::VERSION_HEADER, crate::api::VERSION)
                    .header("X-Cell-Transfer", self.transfer.to_string())
                    .header(crate::cluster::attachments::direct::HEADER, "1")
                    .header("Content-Type", "application/json")
                    .header("Content-Length", length);
                request
                    .headers_mut()
                    .ok_or_else(|| io::Error::other("invalid request headers"))?
                    .extend(headers);
                let request = request.body(body).map_err(io::Error::other)?;
                let response = sender
                    .send_request(request)
                    .await
                    .map_err(io::Error::other)?;
                drop(sender);
                let status = response.status();
                if let Some(leader) = response
                    .headers()
                    .get(crate::api::FOLLOWER_HEADER)
                    .and_then(|value| value.to_str().ok())
                {
                    self.leader.set(leader.to_owned());
                }
                let delegated = response
                    .headers()
                    .get(crate::cluster::attachments::direct::HEADER)
                    .is_some_and(|v| v == "1");
                let bytes = Limited::new(response.into_body(), 8 * 1024 * 1024)
                    .collect()
                    .await
                    .map_err(io::Error::other)?
                    .to_bytes();
                if !status.is_success() {
                    return Err(crate::error::BoundaryError::response(
                        status.as_u16(),
                        &bytes,
                    ));
                }
                if delegated {
                    if status != axum::http::StatusCode::ACCEPTED {
                        return Err(io::Error::other("invalid delegated control status"));
                    }
                    return direct::control(self, &bytes).await;
                }
                Ok(bytes.to_vec())
            };
            // Poll the driver inside this request's timeout. Cancellation drops
            // its socket and buffers rather than leaving an independent task.
            let (_, result) = tokio::join!(connection, operation);
            result
        })
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "daemon response timed out; mutation outcome may be uncertain",
            )
        })?
    }

    /// Read a versioned API resource.
    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> io::Result<T> {
        let body = Full::new(Bytes::new())
            .map_err(|never| match never {})
            .boxed_unsync();
        let bytes = self.send(Method::GET, path, body, 0).await?;
        serde_json::from_slice(&bytes).map_err(io::Error::other)
    }

    /// Submit a typed JSON mutation. The caller owns its idempotency identity.
    pub async fn post<T: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        value: &T,
    ) -> io::Result<R> {
        let bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
        self.post_bytes(path, bytes).await
    }

    /// Submit bounded raw secret bytes with metadata-only request headers.
    pub async fn put_secret(
        &self,
        name: &str,
        request: crate::domain::RequestId,
        expected: Option<crate::secrets::Reference>,
        value: &crate::secrets::Value,
    ) -> io::Result<crate::secrets::Metadata> {
        use axum::http::{HeaderMap, HeaderValue};
        crate::secrets::validate_name(name)?;
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-type",
            HeaderValue::from_static("application/octet-stream"),
        );
        headers.insert(
            crate::secrets::REQUEST_HEADER,
            HeaderValue::from_str(&request.to_string()).map_err(io::Error::other)?,
        );
        if let Some(expected) = expected {
            headers.insert(
                crate::secrets::EXPECTED_HEADER,
                HeaderValue::from_str(&expected.to_string()).map_err(io::Error::other)?,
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
        serde_json::from_slice(&reply).map_err(io::Error::other)
    }

    async fn post_bytes<T: DeserializeOwned>(&self, path: &str, bytes: Vec<u8>) -> io::Result<T> {
        let length = bytes.len() as u64;
        let body = Full::new(Bytes::from(bytes))
            .map_err(|never| match never {})
            .boxed_unsync();
        serde_json::from_slice(&self.send(Method::POST, path, body, length).await?)
            .map_err(io::Error::other)
    }

    /// Transfer verified bytes explicitly, then publish the transport manifest.
    pub async fn import(&self, path: &Path) -> io::Result<(String, PreparedImage)> {
        let image = PreparedImage::load(path).map_err(io::Error::other)?;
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
        let bytes = image.transfer_manifest().map_err(io::Error::other)?;
        let id = image::content_id(&bytes);
        let _: serde_json::Value = self.post_bytes(&format!("/v1/images/{id}"), bytes).await?;
        Ok((id, image))
    }
}
