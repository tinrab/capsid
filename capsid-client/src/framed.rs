use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};

use capsid_protocol::forwarding::{DATA_HEADER_BYTES, MAX_DATA_BYTES, data_header, data_length};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
};

use crate::error::Error;

// A byte stream carried as length-prefixed frames of at most `MAX_DATA_BYTES`,
// with a zero-length frame marking end of stream in each direction. Shutting
// down sends that frame and flushes, without closing the underlying writer.
pub struct Framed<R, W> {
    reader: R,
    writer: W,
    header: [u8; DATA_HEADER_BYTES],
    header_read: usize,
    remaining: usize,
    read_closed: bool,
    outgoing: Vec<u8>,
    written: usize,
    write_closed: bool,
}

impl<R, W> Framed<R, W> {
    pub fn new(reader: R, writer: W) -> Self {
        Self {
            reader,
            writer,
            header: [0; DATA_HEADER_BYTES],
            header_read: 0,
            remaining: 0,
            read_closed: false,
            outgoing: Vec::with_capacity(MAX_DATA_BYTES + DATA_HEADER_BYTES),
            written: 0,
            write_closed: false,
        }
    }
}

impl From<UnixStream> for Framed<OwnedReadHalf, OwnedWriteHalf> {
    fn from(stream: UnixStream) -> Self {
        let (reader, writer) = stream.into_split();
        Self::new(reader, writer)
    }
}

impl<R: Unpin, W: AsyncWrite + Unpin> Framed<R, W> {
    fn drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.written < self.outgoing.len() {
            let count =
                ready!(Pin::new(&mut self.writer).poll_write(cx, &self.outgoing[self.written..]))?;
            if count == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }

            self.written += count;
        }

        self.outgoing.clear();
        self.written = 0;
        Poll::Ready(Ok(()))
    }
}

impl<R: AsyncRead + Unpin, W: Unpin> AsyncRead for Framed<R, W> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.read_closed || buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        while this.remaining == 0 {
            let mut header = ReadBuf::new(&mut this.header[this.header_read..]);
            ready!(Pin::new(&mut this.reader).poll_read(cx, &mut header))?;
            let count = header.filled().len();
            if count == 0 {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    Error::invalid("framed stream ended without an EOF frame"),
                )));
            }

            this.header_read += count;
            if this.header_read < DATA_HEADER_BYTES {
                continue;
            }

            this.header_read = 0;
            match data_length(this.header) {
                Ok(Some(count)) => this.remaining = count,
                Ok(None) => {
                    this.read_closed = true;
                    return Poll::Ready(Ok(()));
                }
                Err(error) => {
                    return Poll::Ready(Err(io::Error::new(io::ErrorKind::InvalidData, error)));
                }
            }
        }

        let count = this.remaining.min(buf.remaining());
        let mut part = ReadBuf::new(buf.initialize_unfilled_to(count));
        ready!(Pin::new(&mut this.reader).poll_read(cx, &mut part))?;
        let count = part.filled().len();
        if count == 0 {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                Error::invalid("framed stream data frame was truncated"),
            )));
        }

        this.remaining -= count;
        buf.advance(count);
        Poll::Ready(Ok(()))
    }
}

impl<R: Unpin, W: AsyncWrite + Unpin> AsyncWrite for Framed<R, W> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.write_closed {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }

        ready!(this.drain(cx))?;
        if bytes.is_empty() {
            return Poll::Ready(Ok(0));
        }

        let count = bytes.len().min(MAX_DATA_BYTES);
        let header = data_header(count)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        this.outgoing.extend_from_slice(&header);
        this.outgoing.extend_from_slice(&bytes[..count]);
        Poll::Ready(Ok(count))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.drain(cx))?;
        Pin::new(&mut this.writer).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.drain(cx))?;
        if !this.write_closed {
            this.outgoing.extend_from_slice(&[0; DATA_HEADER_BYTES]);
            this.write_closed = true;
        }

        ready!(this.drain(cx))?;
        Pin::new(&mut this.writer).poll_flush(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    #[tokio::test]
    async fn test_eof_is_independent_of_physical_pipe_closure_and_preserves_large_reverse_data()
    -> capsid_core::testing::Result {
        let (left, right) = tokio::io::duplex(37);
        let (reader, writer) = tokio::io::split(left);
        let mut left = Framed::new(reader, writer);
        let (reader, writer) = tokio::io::split(right);
        let mut right = Framed::new(reader, writer);
        let payload = vec![0x81; 256 * 1024];
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::try_join!(
                async {
                    left.write_all(b"request").await?;
                    left.shutdown().await?;
                    let mut response = Vec::new();
                    left.read_to_end(&mut response).await?;
                    assert_eq!(response, payload);
                    Ok::<_, io::Error>(())
                },
                async {
                    let mut request = Vec::new();
                    right.read_to_end(&mut request).await?;
                    assert_eq!(request, b"request");
                    right.write_all(&payload).await?;
                    right.shutdown().await
                }
            )?;
            Ok::<_, io::Error>(())
        })
        .await??;
        Ok(())
    }

    #[tokio::test]
    async fn test_physical_disconnect_and_oversized_frames_are_errors()
    -> capsid_core::testing::Result {
        for bytes in [vec![], vec![0, 0, 0, 5, 1], vec![0xff; 4]] {
            let (mut source, stream) = tokio::io::duplex(32);
            source.write_all(&bytes).await?;
            drop(source);
            let (reader, writer) = tokio::io::split(stream);
            let mut framed = Framed::new(reader, writer);
            assert!(framed.read_to_end(&mut Vec::new()).await.is_err());
        }
        Ok(())
    }
}
