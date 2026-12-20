use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use capsid_error::{Error, Result};
use http_body_util::BodyExt as _;
use hyper::{
    Response,
    body::{Body, Bytes, Frame, SizeHint},
};
use tokio::{
    sync::watch,
    time::{self, Instant},
};

use crate::body::ResponseBody;

// A client that connected sends a whole request in this time, or anyone could
// hold all connections of an edge without a word.
const FIRST_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

const IDLE_TIMEOUT: Duration = Duration::from_secs(90);

#[derive(Debug, Clone, Copy)]
struct State {
    requests: usize,
    // Whether there ever was one.
    used: bool,
    // When the connection ends if it stays without a request.
    until: Instant,
}

// The requests on one connection.
#[derive(Clone)]
pub(crate) struct Activity(watch::Sender<State>);

impl Activity {
    pub(crate) fn start() -> Self {
        Self(watch::Sender::new(State {
            requests: 0,
            used: false,
            until: Instant::now() + FIRST_REQUEST_TIMEOUT,
        }))
    }

    pub(crate) fn request(&self) -> Busy {
        self.0.send_modify(|state| {
            state.requests += 1;
            state.used = true;
        });
        Busy(self.clone())
    }

    // Returns once a request has come.
    pub(crate) async fn used(&self) {
        // The sender is here, so this only returns for a request.
        let _ = self.0.subscribe().wait_for(|state| state.used).await;
    }

    // Returns once the connection was without a request for too long.
    pub(crate) async fn ended(&self) {
        let mut states = self.0.subscribe();
        loop {
            let state = *states.borrow_and_update();
            tokio::select! {
                () = time::sleep_until(state.until), if state.requests == 0 => return,
                // The sender is here, so this only returns for a change.
                _ = states.changed() => {}
            }
        }
    }
}

// One request, until its response was sent or given up.
pub(crate) struct Busy(Activity);

impl Busy {
    pub(crate) fn until_sent(self, response: Response<ResponseBody>) -> Response<ResponseBody> {
        response.map(|body| Sending { body, _busy: self }.boxed())
    }
}

impl Drop for Busy {
    fn drop(&mut self) {
        self.0.0.send_modify(|state| {
            state.requests -= 1;
            state.until = Instant::now() + IDLE_TIMEOUT;
        });
    }
}

struct Sending {
    body: ResponseBody,
    _busy: Busy,
}

impl Body for Sending {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn test_a_connection_ends_only_without_a_request() {
        let activity = Activity::start();
        let started = Instant::now();
        activity.ended().await;
        assert_eq!(started.elapsed(), FIRST_REQUEST_TIMEOUT);

        let busy = activity.request();
        let long = time::timeout(IDLE_TIMEOUT * 10, activity.ended());
        assert!(long.await.is_err());
        let finished = Instant::now();
        drop(busy);
        activity.ended().await;
        assert_eq!(finished.elapsed(), IDLE_TIMEOUT);
    }
}
