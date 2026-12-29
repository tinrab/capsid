use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};

use capsid_core::silence::RELAY_IDLE_TIMEOUT;
use capsid_protocol::forwarding::{
    DATA_HEADER_BYTES, MAX_DATA_BYTES, RECEIPT, data_header, data_length, verify_receipt,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, ReadBuf, split},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
};

use crate::{
    error::{Error, Result},
    net::{Activity, Tracked, copy},
};

// A byte stream carried as the guest forwarding protocol's data frames: each
// at most `MAX_DATA_BYTES`, with a zero-length frame marking end of stream in
// each direction. Shutting down sends that frame and flushes, without closing
// the underlying writer.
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

    // The underlying reader and writer; bytes written but not yet flushed are
    // dropped.
    pub fn into_inner(self) -> (R, W) {
        (self.reader, self.writer)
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

// Relays a raw byte stream over the guest forwarding protocol's data frames,
// then exchanges the completion receipts once both directions have ended.
pub async fn relay_framed<A, B>(raw: &mut A, framed: &mut B) -> Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    relay_framed_within(raw, framed, RELAY_IDLE_TIMEOUT).await
}

// The same, for a connection that may be silent for `idle`.
pub async fn relay_framed_within<A, B>(raw: &mut A, framed: &mut B, idle: Duration) -> Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let activity = Activity::within(idle);
    let transfer = async {
        let (incoming, outgoing) = split(framed);
        let mut stream = Framed::new(incoming, outgoing);
        copy(&mut Tracked::new(raw, activity.clone()), &mut stream).await?;
        let (mut incoming, mut outgoing) = stream.into_inner();
        outgoing.write_all(RECEIPT).await?;
        outgoing.flush().await?;
        let mut receipt = [0; RECEIPT.len()];
        incoming.read_exact(&mut receipt).await?;
        verify_receipt(receipt)?;
        Ok(())
    };
    activity.bound(transfer).await
}

#[cfg(test)]
mod tests;
