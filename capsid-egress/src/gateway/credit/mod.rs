use std::{
    future::Future,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use capsid_core::{len_u64, units::KIB};
use capsid_host::net::Activity;
use capsid_model::{EgressGrantId, RequestId, time::UnixMillis};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::Instant,
};

use crate::{
    conversion::to_usize,
    error::{Error, Result},
    gateway::{Authority, Authorized},
    grants::{Action, OperationState, Reply, Reservation},
};

const CREDIT_CHUNK_BYTES: u64 = 4 * KIB;

type Pending = Pin<Box<dyn Future<Output = Result<Authorized>> + Send>>;

pub(crate) struct Metered<S, A> {
    inner: S,

    authority: Arc<A>,

    operation: RequestId,

    grant: EgressGrantId,

    deadline: Instant,

    expires_at: UnixMillis,

    reserved: u64,

    used: u64,

    pending: Option<Pending>,

    activity: Activity,
}

impl<S, A: Authority> Metered<S, A> {
    pub(crate) fn create(
        inner: S,
        authority: Arc<A>,
        reservation: &Reservation,
        deadline: Instant,
        activity: Activity,
    ) -> Result<Self> {
        if reservation.state != OperationState::Dispatched || reservation.bytes != 0 {
            return Err(Error::denied(
                "gateway stream cannot replay an existing operation",
            ));
        }
        Ok(Self {
            inner,
            authority,
            operation: reservation.id,
            grant: reservation.grant,
            deadline,
            expires_at: reservation.expires_at,
            reserved: 0,
            used: 0,
            pending: None,
            activity,
        })
    }

    // Bytes the stream may still move, asking the authority for the next
    // chunk once the current one is spent.
    fn credit(&mut self, cx: &mut Context<'_>) -> Poll<Result<usize>> {
        if Instant::now() >= self.deadline {
            return Poll::Ready(Err(Error::denied("gateway operation expired")));
        }

        if self.used < self.reserved {
            return Poll::Ready(to_usize(self.reserved - self.used, "gateway byte credit"));
        }

        if self.pending.is_none() {
            let authority = Arc::clone(&self.authority);
            let id = self.operation;
            let through_bytes = self
                .reserved
                .checked_add(CREDIT_CHUNK_BYTES)
                .ok_or_else(|| Error::internal("gateway byte credit overflow"))?;
            self.pending = Some(Box::pin(async move {
                authority
                    .request(Action::Credit { id, through_bytes })
                    .await
            }));
        }

        let pending = self
            .pending
            .as_mut()
            .ok_or_else(|| Error::internal("missing gateway credit operation"))?;
        let result = ready!(pending.as_mut().poll(cx));
        self.pending = None;
        let authorized = result?;
        self.deadline = self.deadline.min(authorized.deadline(self.expires_at)?);
        let Reply::Reservation(reservation) = authorized.response.reply else {
            return Poll::Ready(Err(Error::internal("invalid gateway credit response")));
        };
        if reservation.id != self.operation
            || reservation.grant != self.grant
            || reservation.expires_at != self.expires_at
            || reservation.state != OperationState::Dispatched
            || reservation.bytes < self.reserved
            || reservation.bytes - self.reserved > CREDIT_CHUNK_BYTES
        {
            return Poll::Ready(Err(Error::internal("invalid gateway byte credit binding")));
        }

        if reservation.bytes == self.reserved {
            return Poll::Ready(Err(Error::quota_exceeded(
                "gateway byte allowance exhausted",
            )));
        }

        self.reserved = reservation.bytes;
        Poll::Ready(to_usize(self.reserved - self.used, "gateway byte credit"))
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

        let credit = ready!(this.credit(cx)).map_err(Error::into_io)?;
        let mut limited =
            ReadBuf::new(buffer.initialize_unfilled_to(credit.min(buffer.remaining())));
        ready!(Pin::new(&mut this.inner).poll_read(cx, &mut limited))?;
        let length = limited.filled().len();
        buffer.advance(length);
        this.used += len_u64(length);
        if length != 0 {
            this.activity.touch();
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

        let credit = ready!(this.credit(cx)).map_err(Error::into_io)?;
        let length =
            ready!(Pin::new(&mut this.inner).poll_write(cx, &bytes[..credit.min(bytes.len())]))?;
        this.used += len_u64(length);
        if length != 0 {
            this.activity.touch();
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

#[cfg(test)]
mod tests;
