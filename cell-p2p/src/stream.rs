use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::time::{Instant, Sleep};
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt};
use tokio_util::sync::CancellationToken;

/// A leased, binary byte stream with an absolute deadline and byte budget.
///
/// Dropping it resets unfinished I/O and releases its stream permit. Write shutdown
/// half-closes the stream; reads may continue until response completion or deadline.
pub struct Stream {
    inner: Compat<libp2p::Stream>,
    read: Guard,
    write: Guard,
    remaining: u64,
    frame_bytes: usize,
    _permit: crate::admission::Permits,
    traffic: Option<Arc<crate::traffic::Traffic>>,
}

impl Stream {
    pub(crate) fn new(
        inner: libp2p::Stream,
        deadline: Instant,
        cancellation: CancellationToken,
        permit: crate::admission::Permits,
        limits: &crate::Limits,
        traffic: Option<Arc<crate::traffic::Traffic>>,
    ) -> Self {
        Self {
            inner: inner.compat(),
            read: Guard::new(deadline, cancellation.clone()),
            write: Guard::new(deadline, cancellation),
            remaining: limits.stream_bytes,
            frame_bytes: limits.frame_bytes,
            _permit: permit,
            traffic,
        }
    }

    /// Send one length-prefixed binary frame. Does not imply remote processing.
    pub async fn write_frame(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.len() > self.frame_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "frame exceeds configured limit",
            ));
        }
        let length = u32::try_from(bytes.len()).map_err(io::Error::other)?;
        self.write_u32(length).await?;
        self.write_all(bytes).await?;
        self.flush().await
    }

    /// Read exactly one bounded frame without waiting for peer EOF afterward.
    pub async fn read_frame(&mut self) -> io::Result<Vec<u8>> {
        let length = self.read_u32().await? as usize;
        if length > self.frame_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "frame exceeds configured limit",
            ));
        }
        let mut bytes = vec![0; length];
        self.read_exact(&mut bytes).await?;
        Ok(bytes)
    }

    fn allowance(
        &mut self,
        maximum: usize,
        cx: &mut Context<'_>,
        read: bool,
    ) -> Poll<io::Result<usize>> {
        let guard = if read {
            &mut self.read
        } else {
            &mut self.write
        };
        guard.allowance(self.traffic.as_deref(), maximum, cx)
    }

    fn refund(&self, bytes: usize) -> io::Result<()> {
        if let Some(traffic) = &self.traffic {
            traffic.refund(bytes)?;
        }
        Ok(())
    }
}

// Split readers and writers may belong to different tasks. Keep their timer
// and cancellation registrations separate so neither half replaces the other's waker.
struct Guard {
    deadline: Pin<Box<Sleep>>,
    cancelled: Pin<Box<dyn Future<Output = ()> + Send>>,
    ready: Pin<Box<Sleep>>,
}

impl Guard {
    fn new(deadline: Instant, cancellation: CancellationToken) -> Self {
        Self {
            deadline: Box::pin(tokio::time::sleep_until(deadline)),
            cancelled: Box::pin(cancellation.cancelled_owned()),
            ready: Box::pin(tokio::time::sleep(std::time::Duration::ZERO)),
        }
    }

    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if self.cancelled.as_mut().poll(cx).is_ready() {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "peer runtime cancelled stream",
            ));
        }
        if self.deadline.as_mut().poll(cx).is_ready() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "peer stream deadline expired",
            ));
        }
        Ok(())
    }

    fn allowance(
        &mut self,
        traffic: Option<&crate::traffic::Traffic>,
        maximum: usize,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<usize>> {
        let Some(traffic) = traffic else {
            return Poll::Ready(Ok(maximum));
        };
        let (count, next) = traffic.take(maximum)?;
        if count > 0 {
            return Poll::Ready(Ok(count));
        }
        self.ready.as_mut().reset(next);
        if self.ready.as_mut().poll(cx).is_ready() {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.read.check(cx)?;
        if buffer.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if self.remaining == 0 {
            return Poll::Ready(Err(io::Error::other("peer stream byte budget exhausted")));
        }
        let maximum = usize::try_from(self.remaining)
            .unwrap_or(usize::MAX)
            .min(buffer.remaining());
        let maximum = std::task::ready!(self.allowance(maximum, cx, true))?;
        let mut limited = ReadBuf::new(buffer.initialize_unfilled_to(maximum));
        let result = Pin::new(&mut self.inner).poll_read(cx, &mut limited);
        let read = limited.filled().len();
        self.refund(maximum - read)?;
        buffer.advance(read);
        self.remaining -= read as u64;
        result
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.write.check(cx)?;
        if bytes.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if self.remaining == 0 {
            return Poll::Ready(Err(io::Error::other("peer stream byte budget exhausted")));
        }
        let maximum = usize::try_from(self.remaining)
            .unwrap_or(usize::MAX)
            .min(bytes.len());
        let maximum = std::task::ready!(self.allowance(maximum, cx, false))?;
        match Pin::new(&mut self.inner).poll_write(cx, &bytes[..maximum]) {
            Poll::Ready(Ok(written)) => {
                self.refund(maximum - written)?;
                self.remaining -= written as u64;
                Poll::Ready(Ok(written))
            }
            other => {
                self.refund(maximum)?;
                other
            }
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.write.check(cx)?;
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.write.check(cx)?;
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
