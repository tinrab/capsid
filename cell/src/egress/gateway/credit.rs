//! Charge both stream directions before the underlying socket can perform I/O.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::watch;
use tokio::time::Instant;

use super::{Authority, Authorized};
use crate::domain::RequestId;
use crate::egress::grants::{Action, OperationState, Reply, Reservation};

#[cfg(test)]
mod tests;

const CREDIT_CHUNK: u64 = 4096;
type Pending = Pin<Box<dyn Future<Output = io::Result<Authorized>> + Send>>;

/// Bounded-credit stream shared by its read and write directions. Dropping it
/// cancels pending authority I/O and closes its underlying transport.
pub struct Metered<S, A> {
    inner: S,
    authority: Arc<A>,
    operation: RequestId,
    grant: crate::domain::EgressGrantId,
    generation: std::num::NonZeroU64,
    deadline: Instant,
    deadline_millis: i64,
    reserved: u64,
    used: u64,
    pending: Option<Pending>,
    activity: watch::Sender<Instant>,
}

impl<S, A: Authority> Metered<S, A> {
    /// Wrap an admitted, dispatched operation. The caller owns absolute/idle
    /// cancellation while no socket readiness event is being polled.
    pub fn new(
        inner: S,
        authority: Arc<A>,
        reservation: &Reservation,
        deadline: Instant,
        activity: watch::Sender<Instant>,
    ) -> io::Result<Self> {
        if reservation.state != OperationState::Dispatched || reservation.bytes != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "gateway stream cannot replay an existing operation",
            ));
        }
        Ok(Self {
            inner,
            authority,
            operation: reservation.id,
            grant: reservation.grant,
            generation: reservation.generation,
            deadline,
            deadline_millis: reservation.deadline_millis,
            reserved: 0,
            used: 0,
            pending: None,
            activity,
        })
    }

    fn credit(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        if Instant::now() >= self.deadline {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "gateway operation expired",
            )));
        }
        if self.used < self.reserved {
            return Poll::Ready(Ok(
                usize::try_from(self.reserved - self.used).map_err(io::Error::other)?
            ));
        }
        if self.pending.is_none() {
            let authority = Arc::clone(&self.authority);
            let id = self.operation;
            let through_bytes = self
                .reserved
                .checked_add(CREDIT_CHUNK)
                .ok_or_else(|| io::Error::other("gateway byte credit overflow"))?;
            self.pending = Some(Box::pin(async move {
                authority
                    .request(Action::Credit { id, through_bytes })
                    .await
            }));
        }
        let pending = self
            .pending
            .as_mut()
            .ok_or_else(|| io::Error::other("missing gateway credit operation"))?;
        let result = ready!(pending.as_mut().poll(cx));
        self.pending = None;
        let authorized = result?;
        self.deadline = self
            .deadline
            .min(authorized.deadline(self.deadline_millis)?);
        let Reply::Reservation(reservation) = authorized.response.reply else {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid gateway credit response",
            )));
        };
        if reservation.id != self.operation
            || reservation.grant != self.grant
            || reservation.generation != self.generation
            || reservation.deadline_millis != self.deadline_millis
            || reservation.state != OperationState::Dispatched
            || reservation.bytes < self.reserved
            || reservation.bytes - self.reserved > CREDIT_CHUNK
        {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid gateway byte credit binding",
            )));
        }
        if reservation.bytes == self.reserved {
            return Poll::Ready(Err(crate::error::BoundaryError::new(
                crate::error::Category::QuotaExceeded,
                "gateway byte allowance exhausted",
            )
            .into_io()));
        }
        self.reserved = reservation.bytes;
        Poll::Ready(Ok(
            usize::try_from(self.reserved - self.used).map_err(io::Error::other)?
        ))
    }
}

impl<S: AsyncRead + Unpin, A: Authority> AsyncRead for Metered<S, A> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buffer.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let credit = ready!(this.credit(cx))?;
        let mut limited =
            ReadBuf::new(buffer.initialize_unfilled_to(credit.min(buffer.remaining())));
        ready!(Pin::new(&mut this.inner).poll_read(cx, &mut limited))?;
        let length = limited.filled().len();
        buffer.advance(length);
        this.used += u64::try_from(length).map_err(io::Error::other)?;
        if length != 0 {
            this.activity.send_replace(Instant::now());
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin, A: Authority> AsyncWrite for Metered<S, A> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if bytes.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let credit = ready!(this.credit(cx))?;
        let length =
            ready!(Pin::new(&mut this.inner).poll_write(cx, &bytes[..credit.min(bytes.len())]))?;
        this.used += u64::try_from(length).map_err(io::Error::other)?;
        if length != 0 {
            this.activity.send_replace(Instant::now());
        }
        Poll::Ready(Ok(length))
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}
