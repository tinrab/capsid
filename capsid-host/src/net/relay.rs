use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, ReadBuf},
    sync::watch,
    time::Instant,
};

use crate::{Error, timed_out, with_deadline};

const IDLE_TIMEOUT: Duration = Duration::from_secs(300);

pub const SESSION_LIFETIME: Duration = Duration::from_secs(24 * 60 * 60);

pub const RELAY_BUFFER_BYTES: usize = 8192;

// When bytes last moved; clones share it.
#[derive(Clone)]
pub struct Activity(watch::Sender<Instant>);

impl Default for Activity {
    fn default() -> Self {
        Self::new()
    }
}

impl Activity {
    pub fn new() -> Self {
        Self(watch::Sender::new(Instant::now()))
    }

    pub fn touch(&self) {
        self.0.send_replace(Instant::now());
    }

    pub fn subscribe(&self) -> watch::Receiver<Instant> {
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
    pub async fn bound<T, E: From<io::Error>>(
        &self,
        transfer: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        tokio::select! {
            result = tokio::time::timeout(SESSION_LIFETIME, transfer) => {
                result.map_err(|_| timed_out("relay session lifetime").into_io())?
            }
            () = self.idle() => Err(timed_out("relay idle deadline").into_io().into()),
        }
    }
}

// A stream that touches `activity` whenever bytes move through it.
pub struct Tracked<T> {
    inner: T,
    activity: Activity,
}

impl<T> Tracked<T> {
    pub fn new(inner: T, activity: Activity) -> Self {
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
pub async fn copy<A, B>(left: &mut A, right: &mut B) -> io::Result<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin + ?Sized,
    B: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    tokio::io::copy_bidirectional_with_sizes(left, right, RELAY_BUFFER_BYTES, RELAY_BUFFER_BYTES)
        .await
}

// Copies both directions until both close, the session lifetime ends, or no
// byte moves for the idle timeout.
pub async fn relay<A, B>(left: &mut A, right: &mut B) -> io::Result<()>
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
pub async fn relay_until_eof<A, B>(left: &mut A, right: &mut B) -> io::Result<()>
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

// Copies each direction and half-closes its destination at EOF. Once one
// direction ends, the other has `drain` to finish, so a peer that keeps its
// write half open cannot hold the stream.
pub async fn relay_with_drain<A, B>(left: A, right: B, drain: Duration) -> Result<(), Error>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut left_read, mut left_write) = tokio::io::split(left);
    let (mut right_read, mut right_write) = tokio::io::split(right);
    let outbound = async {
        tokio::io::copy(&mut left_read, &mut right_write).await?;
        right_write.shutdown().await
    };
    let inbound = async {
        tokio::io::copy(&mut right_read, &mut left_write).await?;
        left_write.shutdown().await
    };
    tokio::pin!(outbound, inbound);
    tokio::select! {
        result = &mut outbound => {
            result?;
            Ok(with_deadline(drain, "relay drain", &mut inbound).await??)
        }
        result = &mut inbound => {
            result?;
            Ok(with_deadline(drain, "relay drain", &mut outbound).await??)
        }
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use tokio::io::AsyncReadExt as _;

    use super::*;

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

    #[tokio::test]
    async fn test_a_half_close_cannot_hold_the_other_direction_open_past_the_drain() -> Result {
        let (guest, mut client) = tokio::io::duplex(128);
        let (upstream, mut application) = tokio::io::duplex(128);
        let forwarding = relay_with_drain(guest, upstream, Duration::from_secs(1));
        let application = async {
            application.write_all(b"response").await?;
            application.shutdown().await?;
            // Keep its read half alive while the guest keeps its write half alive.
            let mut byte = [0; 1];
            application.read(&mut byte).await
        };
        let client = async {
            let mut bytes = [0; 8];
            client.read_exact(&mut bytes).await?;
            assert_eq!(&bytes, b"response");
            let mut byte = [0; 1];
            assert_eq!(client.read(&mut byte).await?, 0);
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok::<_, io::Error>(())
        };
        tokio::pin!(application, client, forwarding);
        let result = tokio::select! {
            result = &mut forwarding => result,
            _ = &mut application => return Err("application closed before the drain".into()),
            _ = &mut client => return Err("client closed before the bounded drain".into()),
            _ = tokio::time::sleep(Duration::from_secs(2)) => return Err("drain deadline passed".into()),
        };
        let error = result
            .err()
            .ok_or("unbounded half-close reported complete")?;
        assert_eq!(error.category(), capsid_core::Category::TimedOut);
        Ok(())
    }
}
