use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use capsid_core::{Failure, units::KIB};
use capsid_model::egress::RefusalReason;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, ReadBuf, Take};

use crate::{
    error::Error,
    gateway::{allowance::Allowance, record::Tally},
};

const PIECE_BYTES: u64 = 64 * KIB;

// A connection of a program whose bytes count, in both directions, and move
// only as far as the policy's limits leave some.
pub(crate) struct Metered<T> {
    inner: Take<T>,

    allowance: Arc<Allowance>,

    tally: Tally,
}

impl<T: AsyncRead + Unpin> Metered<T> {
    pub(crate) fn new(inner: T, allowance: Arc<Allowance>, tally: Tally) -> Self {
        Self {
            inner: inner.take(0),
            allowance,
            tally,
        }
    }

    pub(crate) fn get_ref(&self) -> &T {
        self.inner.get_ref()
    }

    fn settle(&self, reserved: u64, moved: u64) {
        self.allowance.put_back(reserved.saturating_sub(moved));
        self.tally.moved(moved);
    }

    fn over(&self, error: Error) -> io::Error {
        self.tally.refused(RefusalReason::LimitReached);
        Failure::wrap(error).into_io()
    }
}

fn piece(length: usize) -> u64 {
    u64::try_from(length).map_or(PIECE_BYTES, |length| length.min(PIECE_BYTES))
}

impl<T: AsyncRead + Unpin> AsyncRead for Metered<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buffer.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        let reserved = ready!(this.allowance.poll_bytes(cx, piece(buffer.remaining())))
            .map_err(|error| this.over(error))?;
        this.inner.set_limit(reserved);
        let result = Pin::new(&mut this.inner).poll_read(cx, buffer);
        this.settle(reserved, reserved - this.inner.limit());
        result
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> AsyncWrite for Metered<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if bytes.is_empty() {
            return Poll::Ready(Ok(0));
        }

        let reserved = ready!(this.allowance.poll_bytes(cx, piece(bytes.len())))
            .map_err(|error| this.over(error))?;
        let length = usize::try_from(reserved).map_or(bytes.len(), |most| most.min(bytes.len()));
        let result = Pin::new(this.inner.get_mut()).poll_write(cx, &bytes[..length]);
        let written = match &result {
            Poll::Ready(Ok(written)) => piece(*written),
            _ => 0,
        };
        this.settle(reserved, written);
        result
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.get_mut().inner.get_mut()).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.get_mut().inner.get_mut()).poll_shutdown(cx)
    }
}
