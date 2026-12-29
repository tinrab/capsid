use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
};

use capsid_client::Attachment;
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_model::{NodeId, cluster::Role};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::{private_calls::CallCounter, private_services};

// A stream to a guest on another worker, which breaks once that worker is
// revoked.
pub(crate) struct PeerStream {
    stream: Attachment,

    revoked: Pin<Box<dyn Future<Output = Error> + Send>>,

    broken: bool,
}

impl PeerStream {
    pub(crate) fn new(
        stream: Attachment,
        root: &StateRoot,
        calls: &CallCounter,
        node: NodeId,
    ) -> Self {
        let (root, calls) = (root.clone(), calls.clone());
        Self {
            stream,
            revoked: Box::pin(async move {
                private_services::revoked(&root, &calls, node, Role::Worker).await
            }),
            broken: false,
        }
    }

    fn check(&mut self, context: &mut Context<'_>) -> io::Result<()> {
        if self.broken {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }

        if let Poll::Ready(error) = self.revoked.as_mut().poll(context) {
            self.broken = true;
            return Err(io::Error::new(io::ErrorKind::ConnectionAborted, error));
        }
        Ok(())
    }
}

impl AsyncRead for PeerStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.check(context)?;
        Pin::new(&mut self.stream).poll_read(context, buffer)
    }
}

impl AsyncWrite for PeerStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.check(context)?;
        Pin::new(&mut self.stream).poll_write(context, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check(context)?;
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }
}
