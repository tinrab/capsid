use std::{
    io::{self, Read},
    net::Shutdown,
    path::{Path, PathBuf},
    pin::Pin,
    task::{Context, Poll},
    thread::{self, Builder},
    time::Duration,
};

use capsid_core::ErrorReport;
use capsid_error::{Error, Result};
use capsid_file::{Snapshot, send_failure};
use capsid_protocol::{
    copy::{self, Ack, Action as CopyAction, Receipt, Response},
    read_frame, reason, write_frame,
};
use capsid_runtime::{Channel, DeadlineStream};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::Sleep,
};
use tokio_util::{
    io::SyncIoBridge,
    sync::{CancellationToken, WaitForCancellationFutureOwned},
};

const SENDER_STACK_BYTES: usize = 256 * 1024;
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

pub trait Control {
    fn ready(&self) -> Result<Channel>;

    fn finish(&self, receipt: Option<&Receipt>) -> Result<()>;
}

type Wire<T> = SyncIoBridge<DeadlineIo<T>>;

pub fn run<T: AsyncRead + AsyncWrite + Unpin>(
    inner: T,
    staging: PathBuf,
    request: copy::Request,
    control: &impl Control,
    cancel: CancellationToken,
) -> Result<()> {
    let mut wire = SyncIoBridge::new(DeadlineIo {
        inner,
        deadline: Box::pin(tokio::time::sleep(copy::DEADLINE)),
        cancel: Box::pin(cancel.cancelled_owned()),
    });
    let mut may_have_written = false;
    let transfer = transfer(
        &mut wire,
        &staging,
        &request,
        control,
        &mut may_have_written,
    );
    let closed = control.finish(transfer.as_ref().ok().map(|(receipt, _)| receipt));
    let transfer = match (transfer, closed) {
        (Ok(result), Ok(())) => Ok(result),
        (Err(error), Err(cleanup)) => Err(Error::new(
            error.category(),
            format!(
                "{}; helper cleanup remains pending: {cleanup}",
                error.report()
            ),
        )),
        (Err(error), _) | (_, Err(error)) => Err(error),
    };
    match transfer {
        Ok((receipt, snapshot)) => deliver(&mut wire, &receipt, snapshot),
        Err(error) => report_failure(wire, &request.action, &error, may_have_written),
    }
}

fn transfer<T: AsyncRead + AsyncWrite + Unpin>(
    wire: &mut Wire<T>,
    staging: &Path,
    request: &copy::Request,
    control: &impl Control,
    may_have_written: &mut bool,
) -> Result<(Receipt, Option<Snapshot>)> {
    let upload = match &request.action {
        CopyAction::Upload { identity, .. } => {
            let snapshot = Snapshot::receive(wire, staging)?;
            if snapshot.tree().identity()? != *identity {
                return Err(Error::internal(
                    "upload differs from its requested manifest identity",
                ));
            }
            Some(snapshot)
        }
        CopyAction::Download { .. } => None,
        CopyAction::Layer => {
            return Err(Error::invalid(
                "a stopped sandbox has no running changes to commit",
            ));
        }
    };
    let channel = control.ready()?;
    let mut guest = channel.connect(capsid_protocol::ports::COPY, copy::DEADLINE)?;
    write_frame(&mut guest, request)?;
    let first: Response = read_frame(&mut guest)?;
    match (&request.action, upload, first) {
        (CopyAction::Upload { .. }, Some(snapshot), Response::Ready) => {
            *may_have_written = true;
            let receipt = send_upload(&mut guest, &snapshot, may_have_written)?;
            verify(&receipt, &snapshot, request)?;
            acknowledge(&mut guest, &receipt)?;
            Ok((receipt, None))
        }
        (CopyAction::Upload { .. }, Some(snapshot), reply) => {
            let receipt = completed(reply, may_have_written)?;
            *may_have_written = true;
            verify(&receipt, &snapshot, request)?;
            acknowledge(&mut guest, &receipt)?;
            Ok((receipt, None))
        }
        (CopyAction::Download { path }, None, Response::Ready) => {
            let snapshot = Snapshot::receive(&mut guest, staging)?;
            snapshot.verify_source(path)?;
            let receipt = completed(read_frame(&mut guest)?, may_have_written)?;
            verify(&receipt, &snapshot, request)?;
            acknowledge(&mut guest, &receipt)?;
            Ok((receipt, Some(snapshot)))
        }
        (_, _, reply) => {
            completed(reply, may_have_written)?;
            Err(Error::internal("invalid management copy response"))
        }
    }
}

// Sends the upload while reading the guest's reply, so a guest that rejects
// early stops the sender instead of leaving it blocked.
fn send_upload(
    guest: &mut DeadlineStream,
    snapshot: &Snapshot,
    may_have_written: &mut bool,
) -> Result<Receipt> {
    let mut sender = guest.try_clone()?;
    let (sent, received) = thread::scope(|scope| -> Result<_> {
        let sending = Builder::new()
            .name("managed-copy-send".into())
            .stack_size(SENDER_STACK_BYTES)
            .spawn_scoped(scope, || {
                let result = snapshot.send(&mut sender);
                if result.is_err() {
                    let _ = sender.shutdown(Shutdown::Both);
                }
                result
            })?;
        let received = read_frame::<Response>(guest);
        if !matches!(&received, Ok(Response::Complete { .. })) {
            let _ = guest.shutdown(Shutdown::Write);
        }

        let sent = sending
            .join()
            .map_err(|_| Error::internal("managed copy sender stopped"))?;
        Ok((sent, received))
    })?;
    let receipt = completed(received?, may_have_written)?;
    sent?;
    Ok(receipt)
}

fn deliver<T: AsyncRead + AsyncWrite + Unpin>(
    wire: &mut Wire<T>,
    receipt: &Receipt,
    snapshot: Option<Snapshot>,
) -> Result<()> {
    if let Some(snapshot) = snapshot {
        snapshot.send(wire)?;
    }

    write_frame(
        wire,
        &Response::Complete {
            receipt: receipt.clone(),
        },
    )?;
    let ack: Ack = read_frame(wire)?;
    if ack.request_id != receipt.request_id {
        return Err(Error::internal(
            "managed copy acknowledgement differs from its receipt",
        ));
    }
    Ok(())
}

fn report_failure<T: AsyncRead + AsyncWrite + Unpin>(
    mut wire: Wire<T>,
    action: &CopyAction,
    error: &Error,
    may_have_written: bool,
) -> Result<()> {
    let message = reason::of(error);
    if let CopyAction::Download { .. } = action {
        return Ok(send_failure(&mut wire, &message)?);
    }

    let response = if may_have_written {
        Response::Uncertain { message }
    } else {
        Response::Rejected { message }
    };
    write_frame(&mut wire, &response)?;
    let mut inner = wire.into_inner();
    inner
        .deadline
        .as_mut()
        .reset(tokio::time::Instant::now() + DRAIN_TIMEOUT);
    let mut wire = SyncIoBridge::new(inner);
    let mut discard = [0; 4096];
    while let Ok(count) = wire.read(&mut discard) {
        if count == 0 {
            break;
        }
    }
    Ok(())
}

fn completed(reply: Response, may_have_written: &mut bool) -> Result<Receipt> {
    match reply {
        Response::Complete { receipt } => Ok(receipt),
        Response::Rejected { message } => {
            *may_have_written = false;
            Err(Error::internal(message))
        }
        Response::Uncertain { message } => {
            *may_have_written = true;
            Err(Error::internal(message))
        }
        Response::Ready => Err(Error::internal("unexpected management copy ready response")),
    }
}

fn verify(receipt: &Receipt, snapshot: &Snapshot, request: &copy::Request) -> Result<()> {
    if receipt.request_id != request.request_id
        || receipt.identity != snapshot.tree().identity()?
        || receipt.entries != snapshot.tree().entries.len()
        || receipt.bytes != snapshot.size_bytes()
    {
        return Err(Error::internal(
            "management copy receipt differs from the verified transfer",
        ));
    }
    Ok(())
}

fn acknowledge(guest: &mut DeadlineStream, receipt: &Receipt) -> Result<()> {
    Ok(write_frame(
        guest,
        &Ack {
            request_id: receipt.request_id,
        },
    )?)
}

struct DeadlineIo<T> {
    inner: T,
    deadline: Pin<Box<Sleep>>,
    cancel: Pin<Box<WaitForCancellationFutureOwned>>,
}

impl<T> DeadlineIo<T> {
    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if Future::poll(self.cancel.as_mut(), cx).is_ready() {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        if Future::poll(self.deadline.as_mut(), cx).is_ready() {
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
