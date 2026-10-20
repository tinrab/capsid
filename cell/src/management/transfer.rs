//! Staged management copy shared by standalone controllers and enrolled workers.
use crate::host;
use cell_files::Snapshot;
use cell_protocol::{
    copy::{self, Ack, Action as CopyAction, Receipt, Response},
    read_frame, write_frame,
};
use std::{
    io::{self, Read},
    path::PathBuf,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::Sleep,
};
use tokio_util::{io::SyncIoBridge, sync::CancellationToken};

pub(crate) trait Control {
    fn ready(&self) -> io::Result<PathBuf>;
    fn finish(&self, receipt: Option<&Receipt>) -> io::Result<()>;
}

/// Call on a blocking thread. The owner must outlive this call, including errors.
pub(crate) fn run<T: AsyncRead + AsyncWrite + Unpin>(
    inner: T,
    staging: PathBuf,
    request: copy::Request,
    control: &impl Control,
    cancel: CancellationToken,
) -> io::Result<()> {
    let mut wire = SyncIoBridge::new(DeadlineIo {
        inner,
        deadline: Box::pin(tokio::time::sleep(Duration::from_secs(copy::DEADLINE_SECS))),
        cancel: Box::pin(cancel.cancelled_owned()),
    });
    let mut may_have_written = false;
    let transfer = (|| {
        let upload = match &request.action {
            CopyAction::Upload { identity, .. } => {
                let snapshot = Snapshot::receive(&mut wire, &staging)?;
                if snapshot.tree().identity()? != *identity {
                    return Err(io::Error::other(
                        "upload differs from its requested manifest identity",
                    ));
                }
                Some(snapshot)
            }
            CopyAction::Download { .. } => None,
        };
        let socket = control.ready()?;
        let mut guest = host::connect_vsock(
            &socket,
            copy::PORT,
            Duration::from_secs(copy::DEADLINE_SECS),
        )?;
        write_frame(&mut guest, &request)?;
        let first: Response = read_frame(&mut guest)?;
        match (&request.action, upload, first) {
            (CopyAction::Upload { .. }, Some(snapshot), Response::Ready) => {
                may_have_written = true;
                let mut sender = guest.try_clone()?;
                let (sent, received) = std::thread::scope(|scope| -> io::Result<_> {
                    let sending = std::thread::Builder::new()
                        .name("managed-copy-send".into())
                        .stack_size(256 * 1024)
                        .spawn_scoped(scope, || {
                            let result = snapshot.send(&mut sender);
                            if result.is_err() {
                                let _ = sender.shutdown(std::net::Shutdown::Both);
                            }
                            result
                        })?;
                    let received = read_frame::<Response>(&mut guest);
                    if !matches!(&received, Ok(Response::Complete { .. })) {
                        let _ = guest.shutdown(std::net::Shutdown::Write);
                    }
                    Ok((
                        sending
                            .join()
                            .map_err(|_| io::Error::other("managed copy sender stopped"))?,
                        received,
                    ))
                })?;
                let receipt = completed(received?, &mut may_have_written)?;
                sent?;
                verify(&receipt, &snapshot, &request)?;
                acknowledge(&mut guest, &receipt)?;
                Ok((receipt, None))
            }
            (CopyAction::Upload { .. }, Some(snapshot), reply) => {
                let receipt = completed(reply, &mut may_have_written)?;
                may_have_written = true;
                verify(&receipt, &snapshot, &request)?;
                acknowledge(&mut guest, &receipt)?;
                Ok((receipt, None))
            }
            (CopyAction::Download { path }, None, Response::Ready) => {
                let snapshot = Snapshot::receive(&mut guest, &staging)?;
                snapshot.verify_source(path)?;
                let receipt = completed(read_frame(&mut guest)?, &mut may_have_written)?;
                verify(&receipt, &snapshot, &request)?;
                acknowledge(&mut guest, &receipt)?;
                Ok((receipt, Some(snapshot)))
            }
            (_, _, reply) => {
                completed(reply, &mut may_have_written)?;
                Err(io::Error::other("invalid management copy response"))
            }
        }
    })();
    let closed = control.finish(transfer.as_ref().ok().map(|(receipt, _)| receipt));
    let transfer = match (transfer, closed) {
        (Ok(result), Ok(())) => Ok(result),
        (Err(error), Err(cleanup)) => Err(io::Error::new(
            error.kind(),
            format!("{error}; helper cleanup remains pending: {cleanup}"),
        )),
        (Err(error), _) | (_, Err(error)) => Err(error),
    };
    match transfer {
        Ok((receipt, snapshot)) => {
            if let Some(snapshot) = snapshot {
                snapshot.send(&mut wire)?;
            }
            write_frame(
                &mut wire,
                &Response::Complete {
                    receipt: receipt.clone(),
                },
            )?;
            let ack: Ack = read_frame(&mut wire)?;
            if ack.request_id != receipt.request_id {
                return Err(io::Error::other(
                    "managed copy acknowledgement differs from its receipt",
                ));
            }
            Ok(())
        }
        Err(error) => {
            let message: String = error.to_string().chars().take(512).collect();
            match request.action {
                CopyAction::Upload { .. } => {
                    let sent = write_frame(
                        &mut wire,
                        &if may_have_written {
                            Response::Uncertain { message }
                        } else {
                            Response::Rejected { message }
                        },
                    );
                    if sent.is_ok() {
                        let mut inner = wire.into_inner();
                        inner
                            .deadline
                            .as_mut()
                            .reset(tokio::time::Instant::now() + Duration::from_secs(2));
                        wire = SyncIoBridge::new(inner);
                        let mut discard = [0; 4096];
                        while let Ok(count) = wire.read(&mut discard) {
                            if count == 0 {
                                break;
                            }
                        }
                    }
                    sent
                }
                CopyAction::Download { .. } => Snapshot::send_failure(&mut wire, &message),
            }
        }
    }
}

fn completed(reply: Response, may_have_written: &mut bool) -> io::Result<Receipt> {
    match reply {
        Response::Complete { receipt } => Ok(receipt),
        Response::Rejected { message } => {
            *may_have_written = false;
            Err(io::Error::other(message))
        }
        Response::Uncertain { message } => {
            *may_have_written = true;
            Err(io::Error::other(message))
        }
        Response::Ready => Err(io::Error::other(
            "unexpected management copy ready response",
        )),
    }
}

fn verify(receipt: &Receipt, snapshot: &Snapshot, request: &copy::Request) -> io::Result<()> {
    if receipt.request_id != request.request_id
        || receipt.identity != snapshot.tree().identity()?
        || receipt.entries != snapshot.tree().entries.len()
        || receipt.bytes != snapshot.size_bytes()
    {
        return Err(io::Error::other(
            "management copy receipt differs from the verified transfer",
        ));
    }
    Ok(())
}

fn acknowledge(guest: &mut host::DeadlineStream, receipt: &Receipt) -> io::Result<()> {
    write_frame(
        guest,
        &Ack {
            request_id: receipt.request_id.clone(),
        },
    )
}

struct DeadlineIo<T> {
    inner: T,
    deadline: Pin<Box<Sleep>>,
    cancel: Pin<Box<tokio_util::sync::WaitForCancellationFutureOwned>>,
}
impl<T> DeadlineIo<T> {
    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if std::future::Future::poll(self.cancel.as_mut(), cx).is_ready() {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        if std::future::Future::poll(self.deadline.as_mut(), cx).is_ready() {
            Err(io::ErrorKind::TimedOut.into())
        } else {
            Ok(())
        }
    }
}
impl<T: AsyncRead + Unpin> AsyncRead for DeadlineIo<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Err(error) = this.check(cx) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut this.inner).poll_read(cx, buffer)
    }
}
impl<T: AsyncWrite + Unpin> AsyncWrite for DeadlineIo<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if let Err(error) = this.check(cx) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut this.inner).poll_write(cx, bytes)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Err(error) = this.check(cx) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}
