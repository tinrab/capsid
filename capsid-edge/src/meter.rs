use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Instant,
};

use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_model::{RouteId, edge::Used};
use http_body_util::BodyExt as _;
use hyper::{
    Response, StatusCode,
    body::{Body, Bytes, Frame, SizeHint},
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::io::{InspectReader, InspectWriter};

use crate::{body::ResponseBody, upstream::Upstream};

// A response that tells how long it took once its body is sent, or the client
// has left.
pub(crate) struct Timed {
    body: ResponseBody,
    upstream: Arc<dyn Upstream>,
    route: RouteId,
    status: StatusCode,
    started: Instant,
}

impl Timed {
    pub(crate) fn wrap(
        response: Response<ResponseBody>,
        upstream: &Arc<dyn Upstream>,
        route: RouteId,
        started: Instant,
    ) -> Response<ResponseBody> {
        let status = response.status();
        let upstream = Arc::clone(upstream);
        response.map(|body| {
            Self {
                body,
                upstream,
                route,
                status,
                started,
            }
            .boxed()
        })
    }
}

impl Drop for Timed {
    fn drop(&mut self) {
        let took = self.started.elapsed();
        self.upstream
            .answered(self.route, self.status.as_u16(), took);
    }
}

impl Body for Timed {
    type Data = Bytes;

    type Error = Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>>>> {
        Pin::new(&mut self.body).poll_frame(context)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

// Counts one request for its project, with the bytes of both bodies.
#[derive(Clone)]
pub(crate) struct Meter {
    upstream: Arc<dyn Upstream>,
    route: RouteId,
}

impl Meter {
    // For a request that a replica or a function took.
    pub(crate) fn start(upstream: &Arc<dyn Upstream>, route: RouteId) -> Self {
        let meter = Self {
            upstream: Arc::clone(upstream),
            route,
        };
        meter.add(Used {
            requests: 1,
            bytes: 0,
        });
        meter
    }

    pub(crate) fn bytes(&self, count: usize) {
        if count > 0 {
            self.add(Used {
                requests: 0,
                bytes: len_u64(count),
            });
        }
    }

    fn add(&self, used: Used) {
        self.upstream.used(self.route, used);
    }

    // Counts what an upgraded connection carries both ways.
    pub(crate) fn watch<S>(
        &self,
        stream: S,
    ) -> InspectWriter<
        InspectReader<S, impl FnMut(&[u8]) + Unpin + use<S>>,
        impl FnMut(&[u8]) + Unpin + use<S>,
    >
    where
        S: AsyncRead + AsyncWrite,
    {
        let (read, written) = (self.clone(), self.clone());
        InspectWriter::new(
            InspectReader::new(stream, move |data: &[u8]| read.bytes(data.len())),
            move |data: &[u8]| written.bytes(data.len()),
        )
    }
}
