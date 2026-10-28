//! Async byte stream over the existing bounded guest TCP-forwarding data frames.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use cell_protocol::forwarding::DATA_LIMIT;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::UnixStream;

pub(super) struct Transport {
    stream: UnixStream,
    header: [u8; 4],
    header_read: usize,
    remaining: usize,
    read_eof: bool,
    output: Box<[u8; DATA_LIMIT + 4]>,
    output_start: usize,
    output_end: usize,
    write_eof: bool,
}

impl Transport {
    pub(super) fn new(stream: UnixStream) -> Self {
        Self {
            stream,
            header: [0; 4],
            header_read: 0,
            remaining: 0,
            read_eof: false,
            output: Box::new([0; DATA_LIMIT + 4]),
            output_start: 0,
            output_end: 0,
            write_eof: false,
        }
    }

    fn flush_frame(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.output_start < self.output_end {
            let count = ready!(
                Pin::new(&mut self.stream)
                    .poll_write(cx, &self.output[self.output_start..self.output_end])
            )?;
            if count == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.output_start += count;
        }
        self.output_start = 0;
        self.output_end = 0;
        Poll::Ready(Ok(()))
    }
}

impl AsyncRead for Transport {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.read_eof || bytes.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if this.remaining == 0 {
            while this.header_read < 4 {
                let mut header = ReadBuf::new(&mut this.header[this.header_read..]);
                ready!(Pin::new(&mut this.stream).poll_read(cx, &mut header))?;
                let count = header.filled().len();
                if count == 0 {
                    return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
                }
                this.header_read += count;
            }
            this.remaining = u32::from_be_bytes(this.header) as usize;
            this.header_read = 0;
            if this.remaining > DATA_LIMIT {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "oversized guest forwarding data frame",
                )));
            }
            if this.remaining == 0 {
                this.read_eof = true;
                return Poll::Ready(Ok(()));
            }
        }
        let limit = bytes.remaining().min(this.remaining);
        let count = {
            let mut payload = ReadBuf::new(bytes.initialize_unfilled_to(limit));
            ready!(Pin::new(&mut this.stream).poll_read(cx, &mut payload))?;
            payload.filled().len()
        };
        if count == 0 {
            return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
        }
        this.remaining -= count;
        bytes.advance(count);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Transport {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.write_eof {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        ready!(this.flush_frame(cx))?;
        let count = bytes.len().min(DATA_LIMIT);
        if count == 0 {
            return Poll::Ready(Ok(0));
        }
        this.output[..4].copy_from_slice(&(count as u32).to_be_bytes());
        this.output[4..count + 4].copy_from_slice(&bytes[..count]);
        this.output_end = count + 4;
        Poll::Ready(Ok(count))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.flush_frame(cx))?;
        Pin::new(&mut this.stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.flush_frame(cx))?;
        if !this.write_eof {
            this.output[..4].fill(0);
            this.output_end = 4;
            this.write_eof = true;
        }
        ready!(this.flush_frame(cx))?;
        Pin::new(&mut this.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn test_http_transport_bounds_writes_and_preserves_fragmented_headers_and_half_close()
    -> io::Result<()> {
        let (client, mut peer) = UnixStream::pair()?;
        let mut transport = Transport::new(client);
        let peer = tokio::spawn(async move {
            let mut received = Vec::new();
            loop {
                let length = peer.read_u32().await? as usize;
                if length == 0 {
                    break;
                }
                assert!(length <= DATA_LIMIT);
                let mut bytes = vec![0; length];
                peer.read_exact(&mut bytes).await?;
                received.extend(bytes);
            }
            assert_eq!(received, vec![b'x'; DATA_LIMIT * 2 + 1]);
            peer.write_all(&[0]).await?;
            tokio::task::yield_now().await;
            peer.write_all(&[0, 0, 3]).await?;
            peer.write_all(b"one").await?;
            peer.write_all(&[0; 4]).await?;
            Ok::<_, io::Error>(())
        });
        transport.write_all(&vec![b'x'; DATA_LIMIT * 2 + 1]).await?;
        transport.shutdown().await?;
        let mut received = Vec::new();
        transport.read_to_end(&mut received).await?;
        assert_eq!(received, b"one");
        peer.await.map_err(io::Error::other)??;
        Ok(())
    }

    #[tokio::test]
    async fn test_http_transport_rejects_oversized_frames_and_truncated_headers() -> io::Result<()>
    {
        let (client, mut peer) = UnixStream::pair()?;
        let mut transport = Transport::new(client);
        peer.write_all(&((DATA_LIMIT + 1) as u32).to_be_bytes())
            .await?;
        assert_eq!(
            transport
                .read(&mut [0; 1])
                .await
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::InvalidData)
        );
        let (client, mut peer) = UnixStream::pair()?;
        let mut transport = Transport::new(client);
        peer.write_all(&[0; 2]).await?;
        peer.shutdown().await?;
        assert_eq!(
            transport
                .read(&mut [0; 1])
                .await
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::UnexpectedEof)
        );
        Ok(())
    }
}
