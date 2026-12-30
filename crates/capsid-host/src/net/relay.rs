use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use capsid_core::silence::RELAY_IDLE_TIMEOUT;
use tokio::{
    io::{
        self, AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, ReadBuf,
        copy_bidirectional_with_sizes, split,
    },
    sync::watch,
    time::{self, Instant},
};

use crate::{Result, timed_out, with_deadline};

pub const SESSION_TTL: Duration = Duration::from_hours(24);

pub const RELAY_BUFFER_BYTES: usize = 8192;

// When bytes last moved; clones share it.
#[derive(Clone)]
pub struct Activity {
    last: watch::Sender<Instant>,

    idle: Duration,
}

impl Default for Activity {
    fn default() -> Self {
        Self::new()
    }
}

impl Activity {
    pub fn new() -> Self {
        Self::within(RELAY_IDLE_TIMEOUT)
    }

    pub fn within(idle: Duration) -> Self {
        Self {
            last: watch::Sender::new(Instant::now()),
            idle,
        }
    }

    pub fn touch(&self) {
        self.last.send_replace(Instant::now());
    }

    pub fn subscribe(&self) -> watch::Receiver<Instant> {
        self.last.subscribe()
    }

    // Ends once no byte has moved for the idle time.
    pub async fn until_idle(&self) {
        let mut activity = self.last.subscribe();
        loop {
            let deadline = *activity.borrow_and_update() + self.idle;
            tokio::select! {
                () = time::sleep_until(deadline) => return,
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
            result = time::timeout(SESSION_TTL, transfer) => {
                // no-slop-allow: no-discarded-error -- `Elapsed` says only that the time passed, which the message states
                result.map_err(|_| timed_out("relay session lifetime").into_io())?
            }
            () = self.until_idle() => Err(timed_out("relay idle deadline").into_io().into()),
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

    pub fn get_ref(&self) -> &T {
        &self.inner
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
    copy_bidirectional_with_sizes(left, right, RELAY_BUFFER_BYTES, RELAY_BUFFER_BYTES).await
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

// Copies both directions as `relay` does, but holds each piece it reads for
// what `hold` answers then before writing it, for a fault that slows a
// connection.
pub async fn relay_held<A, B>(
    left: &mut A,
    right: &mut B,
    hold: impl Fn() -> Duration,
) -> io::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let activity = Activity::new();
    let (mut left_read, mut left_write) = split(Tracked::new(left, activity.clone()));
    let (mut right_read, mut right_write) = split(right);
    let both = async {
        tokio::try_join!(
            held(&mut left_read, &mut right_write, &hold),
            held(&mut right_read, &mut left_write, &hold),
        )
        .map(|_| ())
    };
    activity.bound(both).await
}

async fn held<R, W>(from: &mut R, to: &mut W, hold: &impl Fn() -> Duration) -> io::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut buffer = vec![0; RELAY_BUFFER_BYTES];
    loop {
        let read = from.read(&mut buffer).await?;
        if read == 0 {
            return to.shutdown().await;
        }

        let delay = hold();
        if !delay.is_zero() {
            time::sleep(delay).await;
        }

        to.write_all(&buffer[..read]).await?;
        // A writer may keep what it took until its next write, as a peer
        // tunnel does.
        to.flush().await?;
    }
}

// Copies both directions until either side reaches EOF. For protocols such as
// SFTP with no useful half-close, EOF from one endpoint ends the whole stream,
// including a peer that leaves its write half open.
pub async fn relay_until_eof<A, B>(left: &mut A, right: &mut B) -> io::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut left_read, mut left_write) = split(left);
    let (mut right_read, mut right_write) = split(right);
    tokio::select! {
        result = io::copy(&mut left_read, &mut right_write) => result.map(|_| ()),
        result = io::copy(&mut right_read, &mut left_write) => result.map(|_| ()),
    }
}

// Copies each direction and half-closes its destination at EOF. Once one
// direction ends, the other has `drain` to finish, so a peer that keeps its
// write half open cannot hold the stream.
pub async fn relay_with_drain<A, B>(left: A, right: B, drain: Duration) -> Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut left_read, mut left_write) = split(left);
    let (mut right_read, mut right_write) = split(right);
    let outbound = async {
        io::copy(&mut left_read, &mut right_write).await?;
        right_write.shutdown().await
    };
    let inbound = async {
        io::copy(&mut right_read, &mut left_write).await?;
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
