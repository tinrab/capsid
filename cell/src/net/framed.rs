use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};

use cell_protocol::forwarding::MAX_DATA_BYTES;
use tokio::{
    io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, ReadBuf},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
};

use crate::{
    error::{Error, Result},
    net::Activity,
};

const RECEIPT: &[u8; 4] = b"DONE";

// Relays a raw byte stream over the guest forwarding protocol: length-prefixed
// data frames, a zero-length frame for end of stream, then a completion
// receipt in each direction once both directions have ended.
pub(crate) async fn relay_framed<A, B>(raw: &mut A, framed: &mut B) -> Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let activity = Activity::new();
    let transfer = async {
        let (mut source, mut destination) = tokio::io::split(raw);
        let (mut incoming, mut outgoing) = tokio::io::split(framed);
        let encode = async {
            let mut buffer = [0; MAX_DATA_BYTES];
            loop {
                let count = source.read(&mut buffer).await?;
                outgoing.write_u32(u32::try_from(count)?).await?;
                if count == 0 {
                    outgoing.flush().await?;
                    return Ok::<_, Error>(());
                }

                outgoing.write_all(&buffer[..count]).await?;
                outgoing.flush().await?;
                activity.touch();
            }
        };
        let decode = async {
            let mut buffer = [0; MAX_DATA_BYTES];
            loop {
                let count = usize::try_from(incoming.read_u32().await?)?;
                if count == 0 {
                    destination.shutdown().await?;
                    return Ok::<_, Error>(());
                }

                if count > buffer.len() {
                    return Err(Error::invalid("oversized TCP data frame"));
                }

                incoming.read_exact(&mut buffer[..count]).await?;
                destination.write_all(&buffer[..count]).await?;
                destination.flush().await?;
                activity.touch();
            }
        };
        tokio::try_join!(encode, decode)?;
        outgoing.write_all(RECEIPT).await?;
        outgoing.flush().await?;
        let mut receipt = [0; RECEIPT.len()];
        incoming.read_exact(&mut receipt).await?;
        if receipt != *RECEIPT {
            return Err(Error::invalid("invalid TCP completion receipt"));
        }
        Ok(())
    };
    activity.bound(transfer).await
}

// A byte stream carried as length-prefixed frames of at most `MAX_DATA_BYTES`,
// with a zero-length frame marking end of stream in each direction. Shutting
// down sends that frame and flushes, without closing the underlying writer.
pub struct Framed<R, W> {
    reader: R,
    writer: W,
    header: [u8; 4],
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
            header: [0; 4],
            header_read: 0,
            remaining: 0,
            read_closed: false,
            outgoing: Vec::with_capacity(MAX_DATA_BYTES + 4),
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
                    "framed stream ended without an EOF frame",
                )));
            }

            this.header_read += count;
            if this.header_read < 4 {
                continue;
            }

            this.remaining = u32::from_be_bytes(this.header) as usize;
            this.header_read = 0;
            if this.remaining > MAX_DATA_BYTES {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "oversized frame; check that both ends speak the same protocol",
                )));
            }
            if this.remaining == 0 {
                this.read_closed = true;
                return Poll::Ready(Ok(()));
            }
        }

        let count = this.remaining.min(buf.remaining());
        let mut part = ReadBuf::new(buf.initialize_unfilled_to(count));
        ready!(Pin::new(&mut this.reader).poll_read(cx, &mut part))?;
        let count = part.filled().len();
        if count == 0 {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "framed stream data frame was truncated",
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
        this.outgoing
            .extend_from_slice(&(count as u32).to_be_bytes());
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
            this.outgoing.extend_from_slice(&0u32.to_be_bytes());
            this.write_closed = true;
        }

        ready!(this.drain(cx))?;
        Pin::new(&mut this.writer).poll_flush(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cell_model::Category;

    use super::*;
    use crate::testing;

    #[tokio::test]
    async fn test_half_close_preserves_return_data_and_completion_receipts() -> testing::Result {
        let (mut application, mut raw) = tokio::io::duplex(65536);
        let (mut framed, mut guest) = tokio::io::duplex(65536);
        let operation = async {
            application.write_all(b"request").await?;
            application.shutdown().await?;
            let mut response = Vec::new();
            application.read_to_end(&mut response).await?;
            assert_eq!(response, b"response after FIN");
            Ok::<_, Error>(())
        };
        let backend = async {
            let mut request = Vec::new();
            loop {
                let size = guest.read_u32().await? as usize;
                if size == 0 {
                    break;
                }
                let offset = request.len();
                request.resize(offset + size, 0);
                guest.read_exact(&mut request[offset..]).await?;
            }
            assert_eq!(request, b"request");
            guest.write_u32(18).await?;
            guest.write_all(b"response after FIN").await?;
            guest.write_u32(0).await?;
            let mut receipt = [0; 4];
            guest.read_exact(&mut receipt).await?;
            assert_eq!(&receipt, b"DONE");
            guest.write_all(b"DONE").await?;
            Ok(())
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::try_join!(relay_framed(&mut raw, &mut framed), operation, backend)
        })
        .await??;
        Ok(())
    }

    #[tokio::test]
    async fn test_oversized_guest_frame_is_rejected() -> testing::Result {
        let (_application, mut raw) = tokio::io::duplex(65536);
        let (mut framed, mut guest) = tokio::io::duplex(65536);
        guest.write_u32(u32::MAX).await?;
        let result = relay_framed(&mut raw, &mut framed).await;
        assert_eq!(
            result.err().map(|error| error.category()),
            Some(Category::InvalidInput)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_eof_is_independent_of_physical_pipe_closure_and_preserves_large_reverse_data()
    -> io::Result<()> {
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
        .await
        .map_err(io::Error::other)?
    }

    #[tokio::test]
    async fn test_physical_disconnect_and_oversized_frames_are_errors() -> io::Result<()> {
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
