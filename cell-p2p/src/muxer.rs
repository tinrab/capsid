// Adapted from libp2p-yamux 0.48.0 (MIT), Copyright 2018 Parity Technologies (UK) Ltd.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies
// of the Software, and to permit persons to whom the Software is furnished to do
// so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

//! Standard Yamux with an explicit receive window instead of the wrapper's 1 GiB default.

use futures_util::{
    io::{AsyncRead, AsyncWrite},
    ready,
};
use libp2p::core::{
    muxing::{StreamMuxer, StreamMuxerEvent},
    upgrade::{InboundConnectionUpgrade, OutboundConnectionUpgrade, UpgradeInfo},
};
use std::{
    collections::VecDeque,
    future::{self, Ready},
    io, iter,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};

#[derive(Clone)]
pub(crate) struct Config {
    maximum: usize,
    relay: Option<Arc<crate::relay::Budget>>,
}

impl Config {
    pub fn new(limits: &crate::Limits, relay: Option<Arc<crate::relay::Budget>>) -> Self {
        Self {
            maximum: limits.streams + limits.management_streams + crate::memory::INTERNAL_STREAMS,
            relay,
        }
    }

    fn connection<C: AsyncRead + AsyncWrite + Unpin>(
        self,
        socket: C,
        mode: yamux::Mode,
    ) -> Muxer<C> {
        let mut config = yamux::Config::default();
        config.set_max_num_streams(self.maximum);
        config.set_max_connection_receive_window(Some(
            self.maximum * crate::memory::STREAM_WINDOW_BYTES,
        ));
        Muxer {
            connection: yamux::Connection::new(socket, config, mode),
            maximum: self.maximum,
            incoming: VecDeque::new(),
            waker: None,
            relay: self.relay,
        }
    }
}

impl UpgradeInfo for Config {
    type Info = &'static str;
    type InfoIter = iter::Once<Self::Info>;
    fn protocol_info(&self) -> Self::InfoIter {
        iter::once("/yamux/1.0.0")
    }
}

impl<C: AsyncRead + AsyncWrite + Unpin> InboundConnectionUpgrade<C> for Config {
    type Output = Muxer<C>;
    type Error = io::Error;
    type Future = Ready<io::Result<Self::Output>>;
    fn upgrade_inbound(self, socket: C, _: Self::Info) -> Self::Future {
        future::ready(Ok(self.connection(socket, yamux::Mode::Server)))
    }
}

impl<C: AsyncRead + AsyncWrite + Unpin> OutboundConnectionUpgrade<C> for Config {
    type Output = Muxer<C>;
    type Error = io::Error;
    type Future = Ready<io::Result<Self::Output>>;
    fn upgrade_outbound(self, socket: C, _: Self::Info) -> Self::Future {
        future::ready(Ok(self.connection(socket, yamux::Mode::Client)))
    }
}

pub(crate) struct Muxer<C> {
    connection: yamux::Connection<C>,
    maximum: usize,
    incoming: VecDeque<yamux::Stream>,
    waker: Option<Waker>,
    relay: Option<Arc<crate::relay::Budget>>,
}

impl<C: AsyncRead + AsyncWrite + Unpin> Muxer<C> {
    fn inbound(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<yamux::Stream>> {
        self.connection.poll_next_inbound(cx).map(|stream| {
            stream
                .ok_or_else(|| io::Error::from(io::ErrorKind::ConnectionAborted))?
                .map_err(io_error)
        })
    }
}

impl<C: AsyncRead + AsyncWrite + Unpin> StreamMuxer for Muxer<C> {
    type Substream = crate::relay::Io<yamux::Stream>;
    type Error = io::Error;

    fn poll_inbound(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Self::Substream>> {
        if let Some(stream) = self.incoming.pop_front() {
            return Poll::Ready(crate::relay::Io::new(stream, self.relay.clone()));
        }
        if let Poll::Ready(result) = self.inbound(cx) {
            return Poll::Ready(
                result.and_then(|stream| crate::relay::Io::new(stream, self.relay.clone())),
            );
        }
        self.waker = Some(cx.waker().clone());
        Poll::Pending
    }

    fn poll_outbound(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Self::Substream>> {
        self.connection.poll_new_outbound(cx).map(|result| {
            result
                .map_err(io_error)
                .and_then(|stream| crate::relay::Io::new(stream, self.relay.clone()))
        })
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.connection.poll_close(cx).map_err(io_error)
    }

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<StreamMuxerEvent>> {
        let stream = ready!(self.inbound(cx))?;
        if self.incoming.len() < self.maximum {
            self.incoming.push_back(stream);
            if let Some(waker) = self.waker.take() {
                waker.wake();
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

fn io_error(error: yamux::ConnectionError) -> io::Error {
    match error {
        yamux::ConnectionError::Io(error) => error,
        error => io::Error::other(error),
    }
}
