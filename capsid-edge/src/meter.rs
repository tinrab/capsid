use std::sync::Arc;

use capsid_core::len_u64;
use capsid_model::{RouteId, edge::Used};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::io::{InspectReader, InspectWriter};

use crate::upstream::Upstream;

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
