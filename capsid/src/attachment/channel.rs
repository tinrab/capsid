use std::{
    future::Future,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use capsid_host::net::read_frame;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use uuid::Uuid;

use super::Broker;
use capsid_error::Result;

pub(crate) struct Channel {
    stream: DuplexStream,
    cancelled: Pin<Box<WaitForCancellationFutureOwned>>,
    _registration: Registration,
}

impl AsyncRead for Channel {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        Pin::new(&mut this.stream).poll_read(cx, buffer)
    }
}

impl AsyncWrite for Channel {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        Pin::new(&mut this.stream).poll_write(cx, bytes)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

impl Channel {
    pub(crate) fn new(
        stream: DuplexStream,
        cancel: &CancellationToken,
        registration: Registration,
    ) -> Self {
        Self {
            stream,
            cancelled: Box::pin(cancel.clone().cancelled_owned()),
            _registration: registration,
        }
    }
}

// Removes the broker's entry when dropped, including when opening fails.
pub(crate) struct Registration {
    pub(crate) broker: Arc<Broker>,
    pub(crate) id: Uuid,
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(entry) = capsid_host::lock(&self.broker.entries).remove(&self.id) {
            entry.cancel.cancel();
        }
    }
}

pub(crate) async fn read<T: DeserializeOwned>(channel: &mut Channel) -> Result<T> {
    Ok(read_frame(channel).await?)
}

pub(crate) async fn result(channel: &mut Channel) -> Result<capsid_protocol::GuestResult> {
    let result: capsid_protocol::GuestResult = read(channel).await?;
    result.validate()?;
    Ok(result)
}
