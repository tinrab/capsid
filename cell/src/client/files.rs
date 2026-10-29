use std::{
    io,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    time::Duration,
};

use axum::{
    body::Bytes,
    http::{Method, Request, StatusCode},
};
use cell_files::{Root, Snapshot};
use cell_protocol::{
    copy::{Ack, Action, Receipt, Response},
    read_frame, write_frame,
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::io::SyncIoBridge;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use crate::{
    api::CopyRequest,
    domain::{AttemptId, RequestId},
};

use super::Client;

enum Connection {
    Stream {
        stream: super::Attachment,
        drain: bool,
    },
    Complete(Receipt),
}

impl Client {
    /// Copy caller-owned local files into a guest. Only guest paths, content
    /// identity, and bytes cross the API boundary. Retries reuse the original ID.
    pub async fn copy_into(
        &self,
        resource: &str,
        request_id: RequestId,
        expected_attempt: Option<AttemptId>,
        source: &Path,
        destination: Vec<u8>,
    ) -> io::Result<Receipt> {
        let source = local_path(source)?;
        let snapshot = tokio::task::spawn_blocking(move || {
            Snapshot::capture(
                &Root::open(Path::new("/"))?,
                source.as_os_str().as_bytes(),
                &std::env::temp_dir(),
            )
        })
        .await
        .map_err(io::Error::other)??;
        let identity = snapshot.tree().identity()?;
        let expected_entries = snapshot.tree().entries.len();
        let expected_bytes = snapshot.size_bytes();
        let request = CopyRequest {
            expected_attempt,
            request_id,
            action: Action::Upload {
                path: destination,
                identity: identity.clone(),
            },
        };
        let connection = self.copy_connection(resource, &request).await?;
        let id = request_id.to_string();
        let receipt = match connection {
            Connection::Complete(receipt) => receipt,
            Connection::Stream { stream, drain } => {
                let (reader, writer) = tokio::io::split(stream);
                let cancel = CancellationToken::new();
                let writer = CopyStream {
                    inner: writer,
                    cancelled: Box::pin(cancel.clone().cancelled_owned()),
                };
                let reader = CopyStream {
                    inner: reader,
                    cancelled: Box::pin(cancel.clone().cancelled_owned()),
                };
                let write_handle = tokio::runtime::Handle::current();
                let read_handle = write_handle.clone();
                tokio::task::spawn_blocking(move || -> io::Result<Receipt> {
                    std::thread::scope(|scope| -> io::Result<Receipt> {
                        let sender_stop = cancel.clone();
                        let sending = std::thread::Builder::new()
                            .name("copy-upload".into())
                            .stack_size(256 * 1024)
                            .spawn_scoped(scope, move || {
                                let mut failure = SenderFailure {
                                    stop: sender_stop,
                                    complete: false,
                                };
                                let mut wire = SyncIoBridge::new_with_handle(writer, write_handle);
                                let sent = snapshot.send(&mut wire);
                                failure.complete = sent.is_ok();
                                if sent.is_err() {
                                    let _ = wire.shutdown();
                                }
                                (sent, wire)
                            })?;
                        let mut reader = SyncIoBridge::new_with_handle(reader, read_handle);
                        let received = read_frame::<Response>(&mut reader);
                        if !matches!(&received, Ok(Response::Complete { .. })) {
                            cancel.cancel();
                        }
                        let (sent, mut writer) = sending
                            .join()
                            .map_err(|_| io::Error::other("copy sender stopped unexpectedly"))?;
                        let receipt = match received {
                            Ok(reply) => response(reply)?,
                            Err(error) => {
                                sent?;
                                return Err(error);
                            }
                        };
                        write_frame(
                            &mut writer,
                            &Ack {
                                request_id: receipt.request_id.clone(),
                            },
                        )?;
                        if drain {
                            expect_eof(&mut reader)?;
                        }
                        Ok(receipt)
                    })
                })
                .await
                .map_err(io::Error::other)??
            }
        };
        if receipt.request_id != id
            || receipt.identity != identity
            || receipt.entries != expected_entries
            || receipt.bytes != expected_bytes
        {
            return Err(io::Error::other(
                "copy receipt does not match the original upload",
            ));
        }
        Ok(receipt)
    }

    /// Copy guest data into a client-selected local destination. The receiving
    /// host verifies metadata and payloads before publication and ignores guest IDs.
    pub async fn copy_out(
        &self,
        resource: &str,
        request_id: RequestId,
        expected_attempt: Option<AttemptId>,
        source: Vec<u8>,
        destination: &Path,
    ) -> io::Result<Receipt> {
        let destination = local_path(destination)?;
        let request = CopyRequest {
            expected_attempt,
            request_id,
            action: Action::Download {
                path: source.clone(),
            },
        };
        let Connection::Stream { stream, drain } = self.copy_connection(resource, &request).await?
        else {
            return Err(io::Error::other("download did not open a transfer stream"));
        };
        tokio::task::spawn_blocking(move || -> io::Result<Receipt> {
            let mut wire = SyncIoBridge::new(stream);
            let snapshot = Snapshot::receive(&mut wire, &std::env::temp_dir())?;
            snapshot.verify_source(&source)?;
            let receipt = response(read_frame(&mut wire)?)?;
            if receipt.request_id != request_id.to_string()
                || receipt.identity != snapshot.tree().identity()?
                || receipt.entries != snapshot.tree().entries.len()
                || receipt.bytes != snapshot.size_bytes()
            {
                return Err(io::Error::other(
                    "copy receipt differs from the received snapshot",
                ));
            }
            snapshot.publish(
                &Root::open(Path::new("/"))?,
                destination.as_os_str().as_bytes(),
                None,
            )?;
            write_frame(
                &mut wire,
                &Ack {
                    request_id: receipt.request_id.clone(),
                },
            )?;
            if drain {
                expect_eof(&mut wire)?;
            }
            Ok(receipt)
        })
        .await
        .map_err(io::Error::other)?
    }

    async fn copy_connection(
        &self,
        resource: &str,
        request: &CopyRequest,
    ) -> io::Result<Connection> {
        match self.copy_response(resource, request).await? {
            CopyResponse::Local(connection) => Ok(connection),
            CopyResponse::Proxy(bytes) => match tokio::time::timeout(
                Duration::from_secs(45),
                super::direct::copy(self, &bytes, request),
            )
            .await
            .map_err(io::Error::other)??
            {
                super::direct::Copy::Stream(stream) => Ok(Connection::Stream {
                    stream,
                    drain: true,
                }),
                super::direct::Copy::Complete(receipt) => Ok(Connection::Complete(receipt)),
            },
        }
    }

    async fn copy_response(
        &self,
        resource: &str,
        request: &CopyRequest,
    ) -> io::Result<CopyResponse> {
        // A stopped copy may prepare its management image before returning a route.
        tokio::time::timeout(Duration::from_secs(45), async {
            let bytes = serde_json::to_vec(request).map_err(io::Error::other)?;
            let stream = self.connect().await?;
            let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
                .await
                .map_err(io::Error::other)?;
            tokio::spawn(async move {
                let _ = connection.with_upgrades().await;
            });
            let request = Request::builder()
                .method(Method::POST)
                .uri(resource)
                .header("Host", "cell")
                .header(crate::api::VERSION_HEADER, crate::api::VERSION)
                .header("Connection", "upgrade")
                .header("Upgrade", "cell-files-v1")
                .header(crate::cluster::attachments::direct::HEADER, "1")
                .header("Content-Type", "application/json")
                .header("Content-Length", bytes.len())
                .body(Full::new(Bytes::from(bytes)))
                .map_err(io::Error::other)?;
            let mut reply = sender
                .send_request(request)
                .await
                .map_err(io::Error::other)?;
            let status = reply.status();
            if reply
                .headers()
                .get(crate::cluster::attachments::direct::HEADER)
                .is_some_and(|v| v == "1")
            {
                if status != StatusCode::ACCEPTED {
                    return Err(io::Error::other("invalid delegated copy status"));
                }
                let bytes = Limited::new(reply.into_body(), 64 * 1024)
                    .collect()
                    .await
                    .map_err(io::Error::other)?
                    .to_bytes();
                return Ok(CopyResponse::Proxy(bytes.to_vec()));
            }
            if status == StatusCode::SWITCHING_PROTOCOLS {
                if reply
                    .headers()
                    .get("upgrade")
                    .is_none_or(|value| value != "cell-files-v1")
                {
                    return Err(io::Error::other("unsupported file-copy streaming protocol"));
                }
                return Ok(CopyResponse::Local(Connection::Stream {
                    stream: Box::new(TokioIo::new(
                        hyper::upgrade::on(&mut reply)
                            .await
                            .map_err(io::Error::other)?,
                    )),
                    drain: false,
                }));
            }
            let body = Limited::new(reply.into_body(), cell_protocol::MAX_FRAME_BYTES)
                .collect()
                .await
                .map_err(io::Error::other)?
                .to_bytes();
            if status == StatusCode::OK {
                return Ok(CopyResponse::Local(Connection::Complete(response(
                    serde_json::from_slice(&body).map_err(io::Error::other)?,
                )?)));
            }
            Err(io::Error::other(format!(
                "copy API {status}: {}",
                String::from_utf8_lossy(&body)
            )))
        })
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "copy setup timed out; retry the original request ID to inspect its receipt",
            )
        })?
    }
}

fn expect_eof(wire: &mut impl io::Read) -> io::Result<()> {
    let mut byte = [0; 1];
    if wire.read(&mut byte)? != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected bytes after copy acknowledgement",
        ));
    }
    Ok(())
}

enum CopyResponse {
    Local(Connection),
    Proxy(Vec<u8>),
}

struct SenderFailure {
    stop: CancellationToken,
    complete: bool,
}
impl Drop for SenderFailure {
    fn drop(&mut self) {
        if !self.complete {
            self.stop.cancel();
        }
    }
}

struct CopyStream<W> {
    inner: W,
    cancelled: Pin<Box<WaitForCancellationFutureOwned>>,
}
impl<W: AsyncRead + Unpin> AsyncRead for CopyStream<W> {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.cancelled.as_mut().poll(context).is_ready() {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        Pin::new(&mut this.inner).poll_read(context, bytes)
    }
}
impl<W: AsyncWrite + Unpin> AsyncWrite for CopyStream<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.cancelled.as_mut().poll(context).is_ready() {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        Pin::new(&mut this.inner).poll_write(context, bytes)
    }
    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.cancelled.as_mut().poll(context).is_ready() {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        Pin::new(&mut this.inner).poll_flush(context)
    }
    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(context)
    }
}

fn response(response: Response) -> io::Result<Receipt> {
    match response {
        Response::Complete { receipt } => Ok(receipt),
        Response::Rejected { message } => Err(io::Error::other(format!(
            "copy rejected before publication: {message}"
        ))),
        Response::Uncertain { message } => Err(io::Error::other(format!(
            "copy outcome uncertain; original request will not replay: {message}"
        ))),
        Response::Ready => Err(io::Error::other("unexpected copy completion response")),
    }
}

fn local_path(path: &Path) -> io::Result<PathBuf> {
    let contents = path.as_os_str().as_bytes().ends_with(b"/.");
    let mut selected = match path.file_name() {
        Some(name) => {
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            std::fs::canonicalize(parent)?.join(name)
        }
        None => std::fs::canonicalize(path)?,
    };
    if contents {
        selected.push(".");
    }
    Ok(selected)
}
