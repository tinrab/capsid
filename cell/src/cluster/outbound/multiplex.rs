//! Bounded stream ownership over one authenticated worker-initiated connection.

use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt as _, TokioAsyncReadCompatExt as _};

pub(crate) const MAX_STREAMS: usize = 32;
pub(crate) struct Stream {
    inner: Compat<yamux::Stream>,
    _permit: OwnedSemaphorePermit,
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buffer)
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

type Response = oneshot::Sender<io::Result<Stream>>;

struct Request {
    response: Response,
    permit: OwnedSemaphorePermit,
}

enum Event {
    Opened(Request, Result<yamux::Stream, yamux::ConnectionError>),
    Inbound(Option<Result<yamux::Stream, yamux::ConnectionError>>),
}

#[derive(Clone)]
pub(crate) struct Handle {
    requests: mpsc::Sender<Request>,
    capacity: Arc<Semaphore>,
}

impl Handle {
    pub(crate) async fn open(&self) -> io::Result<Stream> {
        tokio::time::timeout(Duration::from_secs(3), async {
            let permit = Arc::clone(&self.capacity)
                .acquire_owned()
                .await
                .map_err(|_| io::Error::from(io::ErrorKind::NotConnected))?;
            self.open_with_permit(permit).await
        })
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
    }

    pub(crate) async fn try_open(&self) -> io::Result<Stream> {
        let permit = Arc::clone(&self.capacity)
            .try_acquire_owned()
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "multiplex stream capacity reached",
                )
            })?;
        tokio::time::timeout(Duration::from_secs(3), self.open_with_permit(permit))
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
    }

    async fn open_with_permit(&self, permit: OwnedSemaphorePermit) -> io::Result<Stream> {
        let (send, receive) = oneshot::channel();
        self.requests
            .send(Request {
                response: send,
                permit,
            })
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::NotConnected))?;
        receive
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::NotConnected))?
    }

    pub(crate) fn closed(&self) -> bool {
        self.requests.is_closed()
    }
}

pub(crate) struct Driver {
    requests: mpsc::Receiver<Request>,
    incoming: mpsc::Sender<Stream>,
    capacity: Arc<Semaphore>,
}

pub(crate) fn channel() -> (Handle, mpsc::Receiver<Stream>, Driver) {
    let (open, requests) = mpsc::channel(MAX_STREAMS);
    let (incoming, streams) = mpsc::channel(MAX_STREAMS);
    let capacity = Arc::new(Semaphore::new(MAX_STREAMS));
    (
        Handle {
            requests: open,
            capacity: Arc::clone(&capacity),
        },
        streams,
        Driver {
            requests,
            incoming,
            capacity,
        },
    )
}

impl Driver {
    pub(crate) async fn run<T>(mut self, socket: T, mode: yamux::Mode) -> io::Result<()>
    where
        T: AsyncRead + AsyncWrite + Unpin,
    {
        let mut config = yamux::Config::default();
        config
            .set_max_num_streams(MAX_STREAMS)
            .set_max_connection_receive_window(Some(8 * 1024 * 1024));
        let mut connection = yamux::Connection::new(socket.compat(), config, mode);
        let mut pending: Option<Request> = None;
        loop {
            tokio::select! {
                request = self.requests.recv(), if pending.is_none() => {
                    let Some(request) = request else { return Ok(()); };
                    pending = Some(request);
                }
                event = poll_fn(|context| {
                    // Process dropped streams before opening another. Yamux's
                    // stream-limit error terminates the entire connection.
                    if let Poll::Ready(incoming) = connection.poll_next_inbound(context) {
                        return Poll::Ready(Event::Inbound(incoming));
                    }
                    if let Some(response) = pending.take() {
                        match connection.poll_new_outbound(context) {
                            Poll::Ready(result) => return Poll::Ready(Event::Opened(response, result)),
                            Poll::Pending => pending = Some(response),
                        }
                    }
                    Poll::Pending
                }) => match event {
                    Event::Opened(request, result) => {
                        // A cancelled caller drops the stream and releases its capacity.
                        let result = result.map(|stream| Stream { inner: stream.compat(), _permit: request.permit }).map_err(io::Error::other);
                        let _ = request.response.send(result);
                    }
                    Event::Inbound(Some(Ok(stream))) => {
                        // Reject excess streams without buffering unbounded work.
                        if let Ok(permit) = Arc::clone(&self.capacity).try_acquire_owned() {
                            let _ = self.incoming.try_send(Stream { inner: stream.compat(), _permit: permit });
                        }
                    }
                    Event::Inbound(Some(Err(error))) => return Err(io::Error::other(error)),
                    Event::Inbound(None) => return Err(io::ErrorKind::ConnectionReset.into()),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::task::JoinSet;

    #[tokio::test]
    async fn test_idle_connection_services_new_stream_requests() -> io::Result<()> {
        let (client, server) = tokio::io::duplex(65536);
        let (handle, _, client_driver) = channel();
        let (_server_handle, mut incoming, server_driver) = channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(client_driver.run(client, yamux::Mode::Client));
        tasks.spawn(server_driver.run(server, yamux::Mode::Server));
        for _ in 0..20 {
            let mut outgoing = handle.open().await?;
            outgoing.write_all(b"test").await?;
            let mut received = tokio::time::timeout(Duration::from_secs(3), incoming.recv())
                .await
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("inbound channel closed"))?;
            let mut input = [0; 4];
            received.read_exact(&mut input).await?;
            assert_eq!(&input, b"test");
            received.shutdown().await?;
            outgoing.shutdown().await?;
        }
        tasks.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_stream_capacity_preserves_existing_streams_and_recovers() -> io::Result<()> {
        let (client, server) = tokio::io::duplex(65536);
        let (handle, _, client_driver) = channel();
        let (_server_handle, mut incoming, server_driver) = channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(client_driver.run(client, yamux::Mode::Client));
        tasks.spawn(server_driver.run(server, yamux::Mode::Server));
        let mut outgoing = Vec::new();
        let mut received = Vec::new();
        for _ in 0..MAX_STREAMS {
            let mut stream = handle.open().await?;
            stream.write_all(b"x").await?;
            outgoing.push(stream);
            received.push(
                tokio::time::timeout(Duration::from_secs(3), incoming.recv())
                    .await
                    .map_err(io::Error::other)?
                    .ok_or_else(|| io::Error::other("inbound channel closed"))?,
            );
        }
        assert!(handle.open().await.is_err());
        outgoing[0].write_all(b"y").await?;
        let mut data = [0; 2];
        received[0].read_exact(&mut data).await?;
        assert_eq!(&data, b"xy");
        drop(outgoing.pop());
        drop(received.pop());
        let mut next = handle.open().await?;
        next.write_all(b"z").await?;
        tasks.shutdown().await;
        Ok(())
    }
}
