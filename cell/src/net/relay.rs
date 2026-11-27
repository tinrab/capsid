use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::watch,
    time::Instant,
};

use crate::host::timed_out;

pub(crate) const IDLE_TIMEOUT: Duration = Duration::from_secs(300);

pub(crate) const SESSION_LIFETIME: Duration = Duration::from_secs(24 * 60 * 60);

pub(crate) const RELAY_BUFFER_BYTES: usize = 8192;

// When bytes last moved; clones share it.
#[derive(Clone)]
pub(crate) struct Activity(watch::Sender<Instant>);

impl Activity {
    pub(crate) fn new() -> Self {
        Self(watch::Sender::new(Instant::now()))
    }

    pub(crate) fn touch(&self) {
        self.0.send_replace(Instant::now());
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Instant> {
        self.0.subscribe()
    }

    async fn idle(&self) {
        let mut activity = self.0.subscribe();
        loop {
            let deadline = *activity.borrow_and_update() + IDLE_TIMEOUT;
            tokio::select! {
                () = tokio::time::sleep_until(deadline) => return,
                result = activity.changed() => if result.is_err() { return },
            }
        }
    }

    // Ends a transfer at the session lifetime or after the idle timeout
    // passes without a call to `touch`.
    pub(crate) async fn bound<T, E: From<io::Error>>(
        &self,
        transfer: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        tokio::select! {
            result = tokio::time::timeout(SESSION_LIFETIME, transfer) => {
                result.map_err(|_| io::Error::from(timed_out("relay session lifetime")))?
            }
            () = self.idle() => Err(io::Error::from(timed_out("relay idle deadline")).into()),
        }
    }
}

// A stream that touches `activity` whenever bytes move through it.
pub(crate) struct Tracked<T> {
    inner: T,
    activity: Activity,
}

impl<T> Tracked<T> {
    pub(crate) fn new(inner: T, activity: Activity) -> Self {
        Self { inner, activity }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for Tracked<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buffer.filled().len();
        let result = Pin::new(&mut this.inner).poll_read(cx, buffer);
        if matches!(result, Poll::Ready(Ok(()))) && buffer.filled().len() > before {
            this.activity.touch();
        }
        result
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Tracked<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let result = Pin::new(&mut this.inner).poll_write(cx, bytes);
        if matches!(result, Poll::Ready(Ok(count)) if count > 0) {
            this.activity.touch();
        }
        result
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

// Copies both directions until both close and returns the bytes moved from
// `left` to `right` and back. The caller bounds how long it may run.
pub(crate) async fn copy<A, B>(left: &mut A, right: &mut B) -> io::Result<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin + ?Sized,
    B: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    tokio::io::copy_bidirectional_with_sizes(left, right, RELAY_BUFFER_BYTES, RELAY_BUFFER_BYTES)
        .await
}

// Copies both directions until both close, the session lifetime ends, or no
// byte moves for the idle timeout.
pub(crate) async fn relay<A, B>(left: &mut A, right: &mut B) -> io::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let activity = Activity::new();
    let mut left = Tracked::new(left, activity.clone());
    activity.bound(copy(&mut left, right)).await.map(|_| ())
}

// Copies both directions until either side reaches EOF. For protocols such as
// SFTP with no useful half-close, EOF from one endpoint ends the whole stream,
// including a peer that leaves its write half open.
pub(crate) async fn relay_until_eof<A, B>(left: &mut A, right: &mut B) -> io::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut left_read, mut left_write) = tokio::io::split(left);
    let (mut right_read, mut right_write) = tokio::io::split(right);
    tokio::select! {
        result = tokio::io::copy(&mut left_read, &mut right_write) => result.map(|_| ()),
        result = tokio::io::copy(&mut right_read, &mut left_write) => result.map(|_| ()),
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;
    use crate::testing::Result;

    #[tokio::test(start_paused = true)]
    async fn test_traffic_in_either_direction_resets_activity_and_abandoned_channels_become_idle()
    -> Result {
        let (local, mut peer) = tokio::io::duplex(64);
        let activity = Activity::new();
        let started = *activity.0.borrow();
        let mut tracked = Tracked::new(local, activity.clone());
        tokio::time::advance(IDLE_TIMEOUT / 2).await;
        peer.write_all(b"input").await?;
        let mut input = [0; 5];
        tracked.read_exact(&mut input).await?;
        assert_eq!(&input, b"input");
        let read = *activity.0.borrow();
        assert!(read >= started + IDLE_TIMEOUT / 2);
        tokio::time::advance(IDLE_TIMEOUT / 2).await;
        tracked.write_all(b"output").await?;
        let mut output = [0; 6];
        peer.read_exact(&mut output).await?;
        assert_eq!(&output, b"output");
        assert!(*activity.0.borrow() >= read + IDLE_TIMEOUT / 2);
        tokio::time::timeout(IDLE_TIMEOUT + Duration::from_secs(1), activity.idle()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_eof_from_one_side_ends_a_stream_with_a_peer_write_half_open() -> Result {
        let (_peer, mut source) = tokio::io::duplex(1024);
        let (mut storage, mut destination) = tokio::io::duplex(1024);
        storage.shutdown().await?;
        tokio::time::timeout(
            Duration::from_secs(1),
            relay_until_eof(&mut source, &mut destination),
        )
        .await??;
        Ok(())
    }
}
