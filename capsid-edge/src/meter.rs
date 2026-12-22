use std::{sync::Arc, time::Instant};

use capsid_core::len_u64;
use capsid_model::{RouteId, edge::Used};
use hyper::{Response, StatusCode};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::io::{InspectReader, InspectWriter};

use crate::{
    body::{ResponseBody, holding},
    upstream::Upstream,
};

// A request to a route, which tells how long it took once its response is sent,
// or the client has left.
struct Answered {
    upstream: Arc<dyn Upstream>,

    route: RouteId,

    status: StatusCode,

    started: Instant,
}

impl Drop for Answered {
    fn drop(&mut self) {
        let took = self.started.elapsed();
        self.upstream
            .answered(self.route, self.status.as_u16(), took);
    }
}

pub(crate) fn timed(
    response: Response<ResponseBody>,
    upstream: &Arc<dyn Upstream>,
    route: RouteId,
    started: Instant,
) -> Response<ResponseBody> {
    let answered = Answered {
        upstream: Arc::clone(upstream),
        route,
        status: response.status(),
        started,
    };
    response.map(|body| holding(body, answered))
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
    pub(crate) fn watch<S>(&self, stream: S) -> impl AsyncRead + AsyncWrite + Unpin + Send + use<S>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        let (read, written) = (self.clone(), self.clone());
        InspectWriter::new(
            InspectReader::new(stream, move |data: &[u8]| read.bytes(data.len())),
            move |data: &[u8]| written.bytes(data.len()),
        )
    }
}
