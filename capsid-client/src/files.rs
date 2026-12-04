use std::{
    env, fs,
    future::Future,
    io,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    pin::Pin,
    task::{Context, Poll},
    thread::{self, Builder},
    time::Duration,
};

use capsid_file::{Durability, Root, Snapshot};
use capsid_host::with_deadline;
use capsid_model::{
    AttemptId, RequestId,
    api::{CopyRequest, FILES_PROTOCOL, route},
    bundle::Bundle,
};
use capsid_protocol::{
    copy::{Ack, Action, Receipt, Response},
    read_frame, write_frame,
};
use http_body_util::{BodyExt, Full};
use hyper::{
    Method, StatusCode,
    body::Bytes,
    header::{CONTENT_LENGTH, CONTENT_TYPE},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::{
    io::SyncIoBridge,
    sync::{CancellationToken, WaitForCancellationFutureOwned},
};

use crate::{Attachment, Client, DelegatedCopy, Error, Result, exchange};

const COPY_SETUP_TIMEOUT: Duration = Duration::from_secs(45);
const UPLOAD_STACK_BYTES: usize = 256 * 1024;

enum Connection {
    Stream { stream: Attachment, drain: bool },
    Complete(Receipt),
}

impl Client {
    // Pushes a directory's contents, so a bundle publishes into its target
    // instead of nesting below it.
    pub async fn push_bundle(&self, source: &Path) -> Result<Bundle> {
        let source = fs::canonicalize(source)?.join(".");
        let stream = tokio::task::spawn_blocking(move || -> Result<_> {
            let snapshot = Snapshot::capture(
                &Root::open(Path::new("/"))?,
                source.as_os_str().as_bytes(),
                &env::temp_dir(),
            )?;
            let mut stream = Vec::new();
            snapshot.send(&mut stream)?;
            Ok((snapshot.tree().identity()?, stream))
        })
        .await??;
        let (identity, stream) = stream;
        let length = stream.len() as u64;
        let body = Full::new(Bytes::from(stream))
            .map_err(|never| match never {})
            .boxed_unsync();
        let reply = self
            .send(Method::PUT, &route::bundle(&identity), body, length)
            .await?;
        Ok(serde_json::from_slice(&reply)?)
    }

    pub async fn copy_into(
        &self,
        resource: &str,
        request_id: RequestId,
        expected_attempt: Option<AttemptId>,
        source: &Path,
        destination: Vec<u8>,
    ) -> Result<Receipt> {
        let source = local_path(source)?;
        let snapshot = tokio::task::spawn_blocking(move || {
            Snapshot::capture(
                &Root::open(Path::new("/"))?,
                source.as_os_str().as_bytes(),
                &env::temp_dir(),
            )
        })
        .await??;
        let identity = snapshot.tree().identity()?;
        let expected_entries = snapshot.tree().entries.len();
        let expected_bytes = snapshot.size_bytes();
        let request = CopyRequest {
            expected_attempt,
            request_id,
            action: Action::Upload {
                path: destination,
                identity: identity.clone(),
                durable: true,
            },
        };
        let connection = self.copy_connection(resource, &request).await?;
        let receipt = match connection {
            Connection::Complete(receipt) => receipt,
            Connection::Stream { stream, drain } => upload(stream, drain, snapshot).await?,
        };
        if receipt.request_id != request_id
            || receipt.identity != identity
            || receipt.entries != expected_entries
            || receipt.bytes != expected_bytes
        {
            return Err(Error::conflict(
                "copy receipt does not match the original upload",
            ));
        }
        Ok(receipt)
    }

    pub async fn copy_out(
        &self,
        resource: &str,
        request_id: RequestId,
        expected_attempt: Option<AttemptId>,
        source: Vec<u8>,
        destination: &Path,
    ) -> Result<Receipt> {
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
            return Err(Error::internal("download did not open a transfer stream"));
        };
        tokio::task::spawn_blocking(move || -> Result<Receipt> {
            let mut wire = SyncIoBridge::new(stream);
            let snapshot = Snapshot::receive(&mut wire, &env::temp_dir())?;
            snapshot.verify_source(&source)?;
            let receipt = response(read_frame(&mut wire)?)?;
            if receipt.request_id != request_id
                || receipt.identity != snapshot.tree().identity()?
                || receipt.entries != snapshot.tree().entries.len()
                || receipt.bytes != snapshot.size_bytes()
            {
                return Err(Error::conflict(
                    "copy receipt differs from the received snapshot",
                ));
            }

            snapshot.publish(
                &Root::open(Path::new("/"))?,
                destination.as_os_str().as_bytes(),
                None,
                Durability::Synced,
            )?;
            write_frame(
                &mut wire,
                &Ack {
                    request_id: receipt.request_id,
                },
            )?;
            if drain {
                expect_eof(&mut wire)?;
            }
            Ok(receipt)
        })
        .await?
    }

    async fn copy_connection(&self, resource: &str, request: &CopyRequest) -> Result<Connection> {
        match self.copy_response(resource, request).await? {
            CopyResponse::Local(connection) => Ok(connection),
            CopyResponse::Proxy(bytes) => match with_deadline(
                COPY_SETUP_TIMEOUT,
                "delegated copy setup",
                self.delegate()?.copy(self, &bytes, request),
            )
            .await??
            {
                DelegatedCopy::Stream(stream) => Ok(Connection::Stream {
                    stream,
                    drain: true,
                }),
                DelegatedCopy::Complete(receipt) => Ok(Connection::Complete(receipt)),
            },
        }
    }

    async fn copy_response(&self, resource: &str, request: &CopyRequest) -> Result<CopyResponse> {
        // A stopped copy may prepare its management image before returning a route.
        let bytes = serde_json::to_vec(request)?;
        let request = exchange::build(
            exchange::upgrade_request(self.request(Method::POST, resource), FILES_PROTOCOL)
                .header(CONTENT_TYPE, "application/json")
                .header(CONTENT_LENGTH, bytes.len()),
            Full::new(Bytes::from(bytes)),
        )?;
        with_deadline(
            COPY_SETUP_TIMEOUT,
            "copy setup (retry the original request ID to inspect its receipt)",
            async {
                let reply = self.exchange(request).await?;
                if reply.delegated() {
                    return Ok(CopyResponse::Proxy(reply.delegation().await?.to_vec()));
                }

                match reply.status() {
                    StatusCode::SWITCHING_PROTOCOLS => {
                        Ok(CopyResponse::Local(Connection::Stream {
                            stream: reply.upgraded(FILES_PROTOCOL).await?,
                            drain: false,
                        }))
                    }
                    StatusCode::OK => {
                        let body = reply.body(capsid_protocol::MAX_FRAME_BYTES).await?;
                        Ok(CopyResponse::Local(Connection::Complete(response(
                            serde_json::from_slice(&body)?,
                        )?)))
                    }
                    _ => Err(reply.rejection().await),
                }
            },
        )
        .await?
    }
}

fn expect_eof(wire: &mut impl io::Read) -> Result<()> {
    let mut byte = [0; 1];
    if wire.read(&mut byte)? != 0 {
        return Err(Error::invalid(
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

fn response(response: Response) -> Result<Receipt> {
    match response {
        Response::Complete { receipt } => Ok(receipt),
        Response::Rejected { message } => Err(Error::internal(format!(
            "copy rejected before publication: {message}"
        ))),
        Response::Uncertain { message } => Err(Error::internal(format!(
            "copy outcome uncertain; original request will not replay: {message}"
        ))),
        Response::Ready => Err(Error::internal("unexpected copy completion response")),
    }
}

async fn upload(stream: Attachment, drain: bool, snapshot: Snapshot) -> Result<Receipt> {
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
    tokio::task::spawn_blocking(move || -> Result<Receipt> {
        thread::scope(|scope| -> Result<Receipt> {
            let sender_stop = cancel.clone();
            let sending = Builder::new()
                .name("copy-upload".into())
                .stack_size(UPLOAD_STACK_BYTES)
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
                .map_err(|_| Error::internal("copy sender stopped unexpectedly"))?;
            let receipt = match received {
                Ok(reply) => response(reply)?,
                Err(error) => {
                    sent?;
                    return Err(error.into());
                }
            };
            write_frame(
                &mut writer,
                &Ack {
                    request_id: receipt.request_id,
                },
            )?;
            if drain {
                expect_eof(&mut reader)?;
            }
            Ok(receipt)
        })
    })
    .await?
}

fn local_path(path: &Path) -> io::Result<PathBuf> {
    let contents = path.as_os_str().as_bytes().ends_with(b"/.");
    let mut selected = match path.file_name() {
        Some(name) => {
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            fs::canonicalize(parent)?.join(name)
        }
        None => fs::canonicalize(path)?,
    };
    if contents {
        selected.push(".");
    }
    Ok(selected)
}
