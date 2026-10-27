//! Backpressure, activity deadlines, bandwidth pacing, and stream observations.

use std::{
    future::Future as _,
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::watch,
    time::{Instant, Sleep},
};

#[derive(Default)]
pub(super) struct Counters {
    pub active: AtomicU64,
    pub sent: AtomicU64,
    pub received: AtomicU64,
}

/// Polled alongside the owning driver, even while HTTP body backpressure prevents I/O.
#[derive(Clone)]
pub(super) struct Activity {
    changes: watch::Receiver<Instant>,
    timeout: Duration,
}
impl Activity {
    pub async fn expired(mut self) {
        loop {
            let deadline = *self.changes.borrow_and_update() + self.timeout;
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => return,
                result = self.changes.changed() => if result.is_err() {
                    // The driver observes normal transport completion itself.
                    std::future::pending::<()>().await;
                },
            }
        }
    }
}

/// One guard lives exactly as long as its application transport.
pub(super) struct Traffic<T> {
    socket: T,
    counters: Arc<Counters>,
    activity: watch::Sender<Instant>,
    read_ready: Pin<Box<Sleep>>,
    write_ready: Pin<Box<Sleep>>,
    bytes_per_second: u64,
}
impl<T> Traffic<T> {
    pub fn new(
        socket: T,
        counters: Arc<Counters>,
        idle_timeout: Duration,
        bytes_per_second: u64,
    ) -> (Self, Activity) {
        counters.active.fetch_add(1, Ordering::Relaxed);
        let (activity, changes) = watch::channel(Instant::now());
        (
            Self {
                socket,
                counters,
                activity,
                read_ready: Box::pin(tokio::time::sleep(Duration::ZERO)),
                write_ready: Box::pin(tokio::time::sleep(Duration::ZERO)),
                bytes_per_second,
            },
            Activity {
                changes,
                timeout: idle_timeout,
            },
        )
    }
    fn activity(&mut self) {
        self.activity.send_replace(Instant::now());
    }
    fn pace(timer: &mut Pin<Box<Sleep>>, bytes: usize, rate: u64) {
        if rate > 0 {
            timer
                .as_mut()
                .reset(Instant::now() + Duration::from_secs_f64(bytes as f64 / rate as f64));
        }
    }
}
impl<T> Drop for Traffic<T> {
    fn drop(&mut self) {
        self.counters.active.fetch_sub(1, Ordering::Relaxed);
    }
}
impl<T: AsyncRead + Unpin> AsyncRead for Traffic<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.read_ready.as_mut().poll(cx).is_pending() {
            return Poll::Pending;
        }
        let mut chunk = [0; 16 * 1024];
        let count = buffer.remaining().min(chunk.len());
        let mut read = ReadBuf::new(&mut chunk[..count]);
        match Pin::new(&mut self.socket).poll_read(cx, &mut read) {
            Poll::Ready(Ok(())) => {
                let bytes = read.filled().len();
                buffer.put_slice(read.filled());
                if bytes > 0 {
                    self.counters
                        .received
                        .fetch_add(bytes as u64, Ordering::Relaxed);
                    self.activity();
                    let rate = self.bytes_per_second;
                    Self::pace(&mut self.read_ready, bytes, rate);
                }
                Poll::Ready(Ok(()))
            }
            result => result,
        }
    }
}
impl<T: AsyncWrite + Unpin> AsyncWrite for Traffic<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.write_ready.as_mut().poll(cx).is_pending() {
            return Poll::Pending;
        }
        match Pin::new(&mut self.socket).poll_write(cx, &bytes[..bytes.len().min(16 * 1024)]) {
            Poll::Ready(Ok(count)) => {
                if count > 0 {
                    self.counters
                        .sent
                        .fetch_add(count as u64, Ordering::Relaxed);
                    self.activity();
                    let rate = self.bytes_per_second;
                    Self::pace(&mut self.write_ready, count, rate);
                }
                Poll::Ready(Ok(count))
            }
            result => result,
        }
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn idle_watchdog_expires_even_when_body_backpressure_stops_io_polls() -> io::Result<()> {
        let (socket, _peer) = tokio::io::duplex(16);
        let counters = Arc::new(Counters::default());
        let (traffic, activity) =
            Traffic::new(socket, Arc::clone(&counters), Duration::from_millis(20), 0);
        tokio::time::timeout(Duration::from_secs(1), activity.expired())
            .await
            .map_err(io::Error::other)?;
        assert_eq!(counters.active.load(Ordering::Relaxed), 1);
        drop(traffic);
        assert_eq!(counters.active.load(Ordering::Relaxed), 0);
        Ok(())
    }
}
