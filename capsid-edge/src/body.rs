use std::{
    pin::Pin,
    task::{Context, Poll},
};

use capsid_error::{Error, Result};
use http_body_util::combinators::BoxBody;
use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use tokio_util::sync::DropGuard;

use crate::{clock::Clock, meter::Meter};

pub(crate) type ResponseBody = BoxBody<Bytes, Error>;

// A request body on its way to a replica.
pub(crate) struct Upload {
    incoming: Incoming,
    left: u64,
    clock: Clock,
    meter: Meter,
}

impl Upload {
    pub(crate) fn new(incoming: Incoming, most: u64, clock: Clock, meter: Meter) -> Self {
        Self {
            incoming,
            left: most,
            clock,
            meter,
        }
    }
}

impl Body for Upload {
    type Data = Bytes;

    type Error = Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>>>> {
        let polled = Pin::new(&mut self.incoming).poll_frame(context);
        let Poll::Ready(frame) = polled else {
            return Poll::Pending;
        };
        self.clock.touch();
        Poll::Ready(match frame {
            None => None,
            Some(Err(error)) => Some(Err(
                Error::invalid("the client's request broke off").with_source(error)
            )),
            Some(Ok(frame)) => {
                let length = frame
                    .data_ref()
                    .map_or(0, |data| capsid_core::len_u64(data.len()));
                match self.left.checked_sub(length) {
                    Some(left) => {
                        self.left = left;
                        self.meter.bytes(frame.data_ref().map_or(0, Bytes::len));
                        Some(Ok(frame))
                    }
                    None => Some(Err(Error::invalid("the request body is too large"))),
                }
            }
        })
    }

    fn is_end_stream(&self) -> bool {
        self.incoming.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.incoming.size_hint()
    }
}

// A response body on its way to a client. When the client leaves, `replica`
// closes the connection, so that a model stops writing an answer nobody reads.
pub(crate) struct Download {
    incoming: Incoming,
    clock: Clock,
    meter: Meter,
    _replica: DropGuard,
}

impl Download {
    pub(crate) fn new(incoming: Incoming, clock: Clock, meter: Meter, replica: DropGuard) -> Self {
        Self {
            incoming,
            clock,
            meter,
            _replica: replica,
        }
    }
}

impl Body for Download {
    type Data = Bytes;

    type Error = Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>>>> {
        let polled = Pin::new(&mut self.incoming).poll_frame(context);
        let Poll::Ready(frame) = polled else {
            return Poll::Pending;
        };
        self.clock.touch();
        if let Some(Ok(frame)) = &frame {
            self.meter.bytes(frame.data_ref().map_or(0, Bytes::len));
        }
        Poll::Ready(frame.map(|frame| {
            frame.map_err(|error| {
                Error::internal("the replica's response broke off").with_source(error)
            })
        }))
    }

    fn is_end_stream(&self) -> bool {
        self.incoming.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.incoming.size_hint()
    }
}
