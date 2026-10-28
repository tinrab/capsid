use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

const CHUNK: usize = 16 * 1024;
const DATA: u8 = 1;
const FIN: u8 = 2;
const COMPLETE: u8 = 3;
const FAILED: u8 = 4;

struct Packet {
    kind: u8,
    bytes: Vec<u8>,
}

#[derive(Default)]
struct Reader {
    header: [u8; 5],
    header_read: usize,
    bytes: Vec<u8>,
    read: usize,
}

impl Reader {
    fn poll<T: AsyncRead + Unpin>(
        &mut self,
        io: &mut T,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Packet>> {
        while self.header_read < 5 {
            let mut buffer = ReadBuf::new(&mut self.header[self.header_read..]);
            ready!(Pin::new(&mut *io).poll_read(cx, &mut buffer))?;
            if buffer.filled().is_empty() {
                return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
            }
            self.header_read += buffer.filled().len();
            if self.header_read == 5 {
                let length = u32::from_be_bytes([
                    self.header[1],
                    self.header[2],
                    self.header[3],
                    self.header[4],
                ]) as usize;
                let valid = match self.header[0] {
                    DATA => (1..=CHUNK).contains(&length),
                    FIN | COMPLETE => length == 0,
                    FAILED => length <= 256,
                    _ => false,
                };
                if !valid {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid local stream frame",
                    )));
                }
                self.bytes = vec![0; length];
            }
        }
        while self.read < self.bytes.len() {
            let mut buffer = ReadBuf::new(&mut self.bytes[self.read..]);
            ready!(Pin::new(&mut *io).poll_read(cx, &mut buffer))?;
            if buffer.filled().is_empty() {
                return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
            }
            self.read += buffer.filled().len();
        }
        let packet = Packet {
            kind: self.header[0],
            bytes: std::mem::take(&mut self.bytes),
        };
        self.header_read = 0;
        self.read = 0;
        Poll::Ready(Ok(packet))
    }
}

/// Framed private stream transport that preserves binary data, half-close, and I/O errors.
///
/// This codec is only used between local processes after an `Open` reply. Remote
/// application bytes remain unchanged. Call `finish` when a raw CLI exchange ends
/// to distinguish successful bidirectional completion from a late transport failure.
pub struct Tunnel<T> {
    io: T,
    reader: Reader,
    read_bytes: Vec<u8>,
    read_offset: usize,
    read_closed: bool,
    terminal: bool,
    write_bytes: Vec<u8>,
    written: usize,
    fin_queued: bool,
    write_closed: bool,
}

impl<T: AsyncRead + AsyncWrite + Unpin> Tunnel<T> {
    /// Wrap a private stream immediately after the successful local `Open` response.
    pub fn new(io: T) -> Self {
        Self {
            io,
            reader: Reader::default(),
            read_bytes: Vec::new(),
            read_offset: 0,
            read_closed: false,
            terminal: false,
            write_bytes: Vec::new(),
            written: 0,
            fin_queued: false,
            write_closed: false,
        }
    }

    /// Observe the terminal status after both byte directions have finished.
    /// A remote read half-close alone is not proof of successful bidirectional completion.
    pub async fn finish(&mut self) -> io::Result<()> {
        if !self.read_closed || !self.write_closed {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "local stream directions are still open",
            ));
        }
        if self.terminal {
            return Ok(());
        }
        let packet = std::future::poll_fn(|cx| self.reader.poll(&mut self.io, cx)).await?;
        match packet.kind {
            COMPLETE => {
                self.terminal = true;
                Ok(())
            }
            FAILED => Err(failed()),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "missing local stream completion",
            )),
        }
    }

    fn queue(&mut self, kind: u8, bytes: &[u8]) {
        self.write_bytes.clear();
        self.write_bytes.push(kind);
        self.write_bytes.extend((bytes.len() as u32).to_be_bytes());
        self.write_bytes.extend(bytes);
        self.written = 0;
    }

    fn poll_pending(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.written < self.write_bytes.len() {
            let count =
                ready!(Pin::new(&mut self.io).poll_write(cx, &self.write_bytes[self.written..]))
                    .map_err(|_| failed())?;
            if count == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.written += count;
        }
        self.write_bytes.clear();
        self.written = 0;
        Poll::Ready(Ok(()))
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> AsyncRead for Tunnel<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buffer.remaining() == 0 || this.read_closed {
            return Poll::Ready(Ok(()));
        }
        if this.read_offset == this.read_bytes.len() {
            let packet = ready!(this.reader.poll(&mut this.io, cx))?;
            match packet.kind {
                DATA => {
                    this.read_bytes = packet.bytes;
                    this.read_offset = 0;
                }
                FIN => {
                    this.read_closed = true;
                    return Poll::Ready(Ok(()));
                }
                FAILED => return Poll::Ready(Err(failed())),
                _ => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unexpected local stream completion",
                    )));
                }
            }
        }
        let count = buffer
            .remaining()
            .min(this.read_bytes.len() - this.read_offset);
        buffer.put_slice(&this.read_bytes[this.read_offset..this.read_offset + count]);
        this.read_offset += count;
        Poll::Ready(Ok(()))
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> AsyncWrite for Tunnel<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.fin_queued {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "peer stream write direction is closed",
            )));
        }
        ready!(this.poll_pending(cx))?;
        if bytes.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let count = bytes.len().min(CHUNK);
        this.queue(DATA, &bytes[..count]);
        Poll::Ready(Ok(count))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.poll_pending(cx))?;
        Pin::new(&mut this.io).poll_flush(cx).map_err(|_| failed())
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.write_closed {
            return Poll::Ready(Ok(()));
        }
        ready!(this.poll_pending(cx))?;
        if !this.fin_queued {
            this.queue(FIN, &[]);
            this.fin_queued = true;
        }
        ready!(this.poll_pending(cx))?;
        ready!(Pin::new(&mut this.io).poll_flush(cx)).map_err(|_| failed())?;
        ready!(Pin::new(&mut this.io).poll_shutdown(cx)).map_err(|_| failed())?;
        this.write_closed = true;
        Poll::Ready(Ok(()))
    }
}

fn failed() -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionAborted,
        "peer stream failed; remote outcome is unknown",
    )
}

async fn send(writer: &mut (impl AsyncWrite + Unpin), kind: u8, bytes: &[u8]) -> io::Result<()> {
    writer.write_u8(kind).await?;
    writer.write_u32(bytes.len() as u32).await?;
    writer.write_all(bytes).await?;
    writer.flush().await
}

pub(super) async fn serve<L, R>(local: &mut L, remote: &mut R) -> io::Result<()>
where
    L: AsyncRead + AsyncWrite + Unpin,
    R: AsyncRead + AsyncWrite + Unpin,
{
    let (mut local_read, mut local_write) = tokio::io::split(local);
    let (mut remote_read, mut remote_write) = tokio::io::split(remote);
    let result = {
        let upload = async {
            let mut reader = Reader::default();
            loop {
                let packet = std::future::poll_fn(|cx| reader.poll(&mut local_read, cx)).await?;
                match packet.kind {
                    DATA => remote_write.write_all(&packet.bytes).await?,
                    FIN => return remote_write.shutdown().await,
                    _ => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "unexpected local upload frame",
                        ));
                    }
                }
                remote_write.flush().await?;
            }
        };
        let download = async {
            let mut bytes = [0; CHUNK];
            loop {
                let count = remote_read.read(&mut bytes).await?;
                if count == 0 {
                    return send(&mut local_write, FIN, &[]).await;
                }
                send(&mut local_write, DATA, &bytes[..count]).await?;
            }
        };
        tokio::try_join!(upload, download)
    };
    match result {
        Ok(_) => send(&mut local_write, COMPLETE, &[]).await?,
        Err(_) => {
            send(
                &mut local_write,
                FAILED,
                b"peer stream failed; remote outcome is unknown",
            )
            .await?
        }
    }
    local_write.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_binary_half_close_keeps_upload_open_and_observes_completion() -> io::Result<()> {
        let (mut local, client) = tokio::io::duplex(64);
        let (mut remote, mut application) = tokio::io::duplex(64);
        let server = tokio::spawn(async move { serve(&mut local, &mut remote).await });
        let app = tokio::spawn(async move {
            application.write_all(b"reply\0\xff").await?;
            application.shutdown().await?;
            let mut bytes = Vec::new();
            application.read_to_end(&mut bytes).await?;
            assert_eq!(bytes, b"upload after remote half-close\0\xff");
            Ok::<_, io::Error>(())
        });
        let mut client = Tunnel::new(client);
        let mut reply = Vec::new();
        client.read_to_end(&mut reply).await?;
        assert_eq!(reply, b"reply\0\xff");
        client
            .write_all(b"upload after remote half-close\0\xff")
            .await?;
        client.shutdown().await?;
        client.finish().await?;
        app.await.map_err(io::Error::other)??;
        server.await.map_err(io::Error::other)??;
        Ok(())
    }

    struct FailedPeer;
    impl AsyncRead for FailedPeer {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
        }
    }
    impl AsyncWrite for FailedPeer {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(bytes.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn test_peer_io_failure_is_an_error_instead_of_successful_eof() -> io::Result<()> {
        let (mut local, client) = tokio::io::duplex(128);
        let server = tokio::spawn(async move { serve(&mut local, &mut FailedPeer).await });
        let mut client = Tunnel::new(client);
        let mut bytes = Vec::new();
        let result = client.read_to_end(&mut bytes).await;
        assert_eq!(
            result.err().map(|error| error.kind()),
            Some(io::ErrorKind::ConnectionAborted)
        );
        server.await.map_err(io::Error::other)??;
        Ok(())
    }

    #[tokio::test]
    async fn test_private_transport_broken_pipe_is_not_a_stdout_closure() -> io::Result<()> {
        let (server, client) = tokio::io::duplex(64);
        drop(server);
        let mut client = Tunnel::new(client);
        client.write_all(b"dispatched bytes").await?;
        assert_eq!(
            client.flush().await.err().map(|error| error.kind()),
            Some(io::ErrorKind::ConnectionAborted)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_late_failure_after_read_half_close_is_not_successful_completion() -> io::Result<()>
    {
        let (mut server, client) = tokio::io::duplex(128);
        send(&mut server, FIN, &[]).await?;
        send(&mut server, FAILED, b"failure").await?;
        let mut client = Tunnel::new(client);
        let mut bytes = Vec::new();
        client.read_to_end(&mut bytes).await?;
        client.shutdown().await?;
        assert_eq!(
            client.finish().await.err().map(|error| error.kind()),
            Some(io::ErrorKind::ConnectionAborted)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_oversized_local_stream_frame_is_rejected_before_payload_allocation()
    -> io::Result<()> {
        let (mut server, client) = tokio::io::duplex(64);
        server.write_u8(DATA).await?;
        server.write_u32(u32::MAX).await?;
        let mut client = Tunnel::new(client);
        let mut byte = [0];
        let result = client.read(&mut byte).await;
        assert_eq!(
            result.err().map(|error| error.kind()),
            Some(io::ErrorKind::InvalidData)
        );
        Ok(())
    }
}
