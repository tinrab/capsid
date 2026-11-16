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

const RELAY_BUFFER_BYTES: usize = 8192;

pub(crate) struct Activity(watch::Sender<Instant>);

impl Activity {
    pub(crate) fn new() -> Self {
        Self(watch::Sender::new(Instant::now()))
    }

    pub(crate) fn touch(&self) {
        self.0.send_replace(Instant::now());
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
                result.map_err(|_| timed_out("relay session lifetime"))?
            }
            () = self.idle() => Err(timed_out("relay idle deadline").into()),
        }
    }
}

struct Tracked<'a, T> {
    inner: T,
    activity: &'a Activity,
}

impl<T: AsyncRead + Unpin> AsyncRead for Tracked<'_, T> {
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

impl<T: AsyncWrite + Unpin> AsyncWrite for Tracked<'_, T> {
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

// Copies both directions until both close, the session lifetime ends, or no
// byte moves for the idle timeout.
pub(crate) async fn relay<A, B>(left: &mut A, right: &mut B) -> io::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let activity = Activity::new();
    let mut left = Tracked {
        inner: left,
        activity: &activity,
    };
    activity
        .bound(tokio::io::copy_bidirectional_with_sizes(
            &mut left,
            right,
            RELAY_BUFFER_BYTES,
            RELAY_BUFFER_BYTES,
        ))
        .await
        .map(|_| ())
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
        let mut tracked = Tracked {
            inner: local,
            activity: &activity,
        };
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
}
