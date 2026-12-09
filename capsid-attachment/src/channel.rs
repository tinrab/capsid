use std::{
    future::Future,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use capsid_core::sync;
use capsid_error::Result;
use capsid_host::net::read_frame;
use capsid_model::{AttemptId, TicketId};
use capsid_protocol::{GuestAction, GuestResult};
use capsid_runtime::Channel as RuntimeChannel;
use serde::de::DeserializeOwned;
use tokio::{
    io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf},
    task,
};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use crate::Broker;

pub struct Channel {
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

    pub async fn read_frame<T: DeserializeOwned>(&mut self) -> Result<T> {
        Ok(read_frame(self).await?)
    }

    pub async fn result(&mut self) -> Result<GuestResult> {
        let result: GuestResult = self.read_frame().await?;
        result.validate()?;
        Ok(result)
    }
}

// Removes the broker's entry when dropped, including when opening fails.
pub(crate) struct Registration {
    pub(crate) broker: Arc<Broker>,
    pub(crate) id: TicketId,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let removed = sync::lock(&self.broker.entries).remove(&self.id);
        if let Some(entry) = removed {
            entry.cancel.cancel();
        }
    }
}

// Runs a guest request against a VM on this host, off the async runtime.
pub async fn request_local(
    channel: RuntimeChannel,
    attempt: AttemptId,
    request_id: String,
    action: GuestAction,
) -> Result<GuestResult> {
    Ok(task::spawn_blocking(move || channel.request(attempt, &request_id, action)).await??)
}
