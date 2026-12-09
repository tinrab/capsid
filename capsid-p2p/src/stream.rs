use std::{
    future::Future,
    io,
    pin::Pin,
    sync::Arc,
    task::{self, Context, Poll},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::{Instant, Sleep},
};
use tokio_util::{
    compat::{Compat, FuturesAsyncReadCompatExt},
    sync::CancellationToken,
};

use crate::{Error, Limits, admission::Permits, frame, traffic::Traffic};

pub struct Stream {
    inner: Compat<libp2p::Stream>,
    read: Guard,
    write: Guard,
    remaining: u64,
    frame_bytes: usize,
    _permit: Permits,
    traffic: Option<Arc<Traffic>>,
}

impl Stream {
    pub(crate) fn new(
        inner: libp2p::Stream,
        deadline: Instant,
        cancellation: CancellationToken,
        permit: Permits,
        limits: &Limits,
        traffic: Option<Arc<Traffic>>,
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

    pub async fn write_frame(&mut self, bytes: &[u8]) -> io::Result<()> {
        let max = self.frame_bytes;
        frame::write_prefixed(self, bytes, max).await
    }

    pub async fn read_frame(&mut self) -> io::Result<Vec<u8>> {
        let max = self.frame_bytes;
        frame::read_prefixed(self, max).await
    }

    fn refund(&self, bytes: usize) {
        if let Some(traffic) = &self.traffic {
            traffic.refund(bytes);
        }
    }
}

fn exhausted() -> io::Error {
    io::Error::new(io::ErrorKind::QuotaExceeded, Error::StreamBudget)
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
            ready: Box::pin(tokio::time::sleep(Duration::ZERO)),
        }
    }

    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if self.cancelled.as_mut().poll(cx).is_ready() {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                Error::StreamCancelled,
            ));
        }

        if self.deadline.as_mut().poll(cx).is_ready() {
            return Err(io::Error::new(io::ErrorKind::TimedOut, Error::Timeout));
        }
        Ok(())
    }

    fn allowance(
        &mut self,
        traffic: Option<&Traffic>,
        maximum: usize,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<usize>> {
        let Some(traffic) = traffic else {
            return Poll::Ready(Ok(maximum));
        };
        let (count, next) = traffic.take(maximum);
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
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        this.read.check(cx)?;
        if buffer.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        if this.remaining == 0 {
            return Poll::Ready(Err(exhausted()));
        }

        let maximum = usize::try_from(this.remaining)
            .unwrap_or(usize::MAX)
            .min(buffer.remaining());
        let maximum = task::ready!(this.read.allowance(this.traffic.as_deref(), maximum, cx))?;
        let mut limited = ReadBuf::new(buffer.initialize_unfilled_to(maximum));
        let result = Pin::new(&mut this.inner).poll_read(cx, &mut limited);
        let read = limited.filled().len();
        this.refund(maximum - read);
        buffer.advance(read);
        this.remaining -= read as u64;
        result
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.write.check(cx)?;
        if bytes.is_empty() {
            return Poll::Ready(Ok(0));
        }

        if this.remaining == 0 {
            return Poll::Ready(Err(exhausted()));
        }

        let maximum = usize::try_from(this.remaining)
            .unwrap_or(usize::MAX)
            .min(bytes.len());
        let maximum = task::ready!(this.write.allowance(this.traffic.as_deref(), maximum, cx))?;
        match Pin::new(&mut this.inner).poll_write(cx, &bytes[..maximum]) {
            Poll::Ready(Ok(written)) => {
                this.refund(maximum - written);
                this.remaining -= written as u64;
                Poll::Ready(Ok(written))
            }
            other => {
                this.refund(maximum);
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
