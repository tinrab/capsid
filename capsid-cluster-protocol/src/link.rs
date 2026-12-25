use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_client::Attachment;
use capsid_core::{Category, ErrorReport, diagnostic, len_u64, sync};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot};
use capsid_identity::{ControlTransport, Credentials, Info};
use http_body_util::Full;
use hyper::{
    body::{Bytes, Incoming},
    client::conn::http2::{self, SendRequest},
    http::{Request, Response},
    upgrade::Upgraded,
};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use serde::Serialize;
use tokio_rustls::client::TlsStream;

use crate::{
    Call, Controller, HttpError, Route, Traffic,
    client::{self, connect_tls},
};

// A controller whose host is gone is noticed while a request waits for it.
const PING_INTERVAL: Duration = Duration::from_secs(2);

const PING_TIMEOUT: Duration = Duration::from_secs(4);

// A node's connection to the controllers, which its requests share. It stays
// open between requests, and follows the leader and the node's certificate.
#[derive(Clone)]
pub struct Link {
    shared: Arc<Shared>,
}

struct Shared {
    root: StateRoot,

    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    certificate: Option<String>,

    // The controller that answered last.
    leader: Option<Controller>,

    // The ones that didn't, whose hosts may be gone.
    silent: Vec<Controller>,

    open: Vec<Open>,
}

impl State {
    fn answered(&mut self, target: Controller) {
        self.silent.retain(|silent| *silent != target);
    }

    fn fell_silent(&mut self, target: Controller) {
        self.open.retain(|open| open.target != target);
        if !self.silent.contains(&target) {
            self.silent.push(target);
        }
    }

    // Puts the controllers in the order to try them: the one that answered last,
    // then the others as they are `known`, and last those that didn't answer,
    // each of which can take seconds that a lease doesn't have.
    fn order(&self, mut known: Vec<Controller>) -> Vec<Controller> {
        if let Some(leader) = self.leader {
            known.insert(0, leader);
        }

        known.sort_by_key(|controller| self.silent.contains(controller));
        known
    }
}

#[derive(Clone)]
struct Open {
    target: Controller,

    traffic: Traffic,

    sender: SendRequest<Full<Bytes>>,

    _connection: Arc<ServiceTask<Error>>,
}

fn encoded(route: Route, body: &impl Serialize) -> Result<Bytes> {
    let body = serde_json::to_vec(body)?;
    if len_u64(body.len()) > route.max_request_bytes() {
        return Err(Error::invalid("cluster request exceeds its size limit"));
    }
    Ok(body.into())
}

impl Link {
    pub fn new(root: StateRoot) -> Self {
        Self {
            shared: Arc::new(Shared {
                root,
                state: Mutex::default(),
            }),
        }
    }

    pub async fn call<C: Call>(
        &self,
        info: &Info,
        credentials: Option<Credentials<'_>>,
        call: &C,
    ) -> Result<C::Reply> {
        let bytes = self
            .request_bytes(info, credentials, call.route(), call)
            .await?;
        serde_json::from_slice(&bytes)
            .map_err(|error| Error::internal("invalid cluster response").with_source(error))
    }

    pub async fn request_bytes(
        &self,
        info: &Info,
        credentials: Option<Credentials<'_>>,
        route: Route,
        body: &impl Serialize,
    ) -> Result<Vec<u8>> {
        let body = encoded(route, body)?;
        self.attempt(info, route, |target| {
            client::exchange(self, info, target, credentials, route, body.clone())
        })
        .await
    }

    // Takes a connection to the leader over for `protocol`, with the request
    // `body` of `route`.
    pub async fn upgrade(
        &self,
        info: &Info,
        credentials: Credentials<'_>,
        route: Route,
        protocol: &str,
        body: &impl Serialize,
    ) -> Result<TokioIo<Upgraded>> {
        let body = encoded(route, body)?;
        self.attempt(info, route, |target| {
            client::upgrade(
                &self.shared.root,
                info,
                target,
                credentials,
                route,
                protocol,
                body.clone(),
            )
        })
        .await
    }

    // Asks one controller after the other until one answers with a success or
    // may have acted on the request. Of an attempt's two results, the outer
    // error is the transport's and the inner one the controller's.
    async fn attempt<T, F>(
        &self,
        info: &Info,
        route: Route,
        attempt: impl Fn(Controller) -> F,
    ) -> Result<T>
    where
        F: Future<Output = Result<Result<T>>>,
    {
        let mut pending = self.controllers(info)?;
        let mut tried = Vec::new();
        let mut last = None;
        while let Some(target) = pending.pop() {
            if tried.contains(&target) {
                continue;
            }

            tried.push(target);
            let error = match attempt(target).await {
                Ok(Ok(answer)) => {
                    let mut state = sync::lock(&self.shared.state);
                    state.answered(target);
                    state.leader = Some(target);
                    return Ok(answer);
                }
                // The connection still works, whatever the answer.
                Ok(Err(refusal)) => {
                    sync::lock(&self.shared.state).answered(target);
                    // One that another cluster state replaced still answers at its
                    // address. The session is with the one that isn't older.
                    if route == Route::Connect && refusal.category() == Category::Conflict {
                        diagnostic::warning!(
                            "the controller {target} refused this worker: {}",
                            refusal.report()
                        );
                        last = Some(refusal);
                        continue;
                    }
                    refusal
                }
                Err(error) => {
                    sync::lock(&self.shared.state).fell_silent(target);
                    error
                }
            };
            self.forget_leader(target);
            if !client::not_executed(&error) || tried.len() >= client::MAX_ATTEMPTS {
                return Err(error);
            }

            if let Some(leader) = client::leader_hint(&error)
                && info.control_transport == ControlTransport::Tcp
            {
                pending.push(Controller::Remote(leader));
            }

            last = Some(error);
        }
        Err(last.unwrap_or_else(|| Error::busy("no controller is reachable")))
    }

    // The controllers to try, from the end. libp2p control reaches the single
    // controller by its peer identity.
    fn controllers(&self, info: &Info) -> Result<Vec<Controller>> {
        let mut known = Controller::known(&self.shared.root, info)?;
        if info.control_transport == ControlTransport::Libp2p {
            known.truncate(1);
        } else {
            known = sync::lock(&self.shared.state).order(known);
        }

        known.reverse();
        Ok(known)
    }

    fn forget_leader(&self, target: Controller) {
        let mut state = sync::lock(&self.shared.state);
        if state.leader == Some(target) {
            state.leader = None;
        }
    }

    pub(crate) async fn send(
        &self,
        info: &Info,
        target: Controller,
        traffic: Traffic,
        credentials: Option<Credentials<'_>>,
        request: Request<Full<Bytes>>,
    ) -> Result<Response<Incoming>> {
        let mut open = match self.existing(target, traffic, credentials) {
            Some(open) => open,
            None => self.open(info, target, traffic, credentials).await?,
        };
        open.sender.ready().await.map_err(HttpError::from)?;
        Ok(open
            .sender
            .send_request(request)
            .await
            .map_err(HttpError::from)?)
    }

    fn existing(
        &self,
        target: Controller,
        traffic: Traffic,
        credentials: Option<Credentials<'_>>,
    ) -> Option<Open> {
        let mut state = sync::lock(&self.shared.state);
        let certificate = credentials.map(|credentials| credentials.certificate);
        if state.certificate.as_deref() != certificate {
            state.open.clear();
            state.certificate = certificate.map(str::to_owned);
        }

        state.open.retain(|open| !open.sender.is_closed());
        state
            .open
            .iter()
            .find(|open| open.target == target && open.traffic == traffic)
            .cloned()
    }

    async fn open(
        &self,
        info: &Info,
        target: Controller,
        traffic: Traffic,
        credentials: Option<Credentials<'_>>,
    ) -> Result<Open> {
        let root = &self.shared.root;
        let stream: TlsStream<Attachment> =
            connect_tls(root, info, target, traffic, credentials, &[HTTP2]).await?;
        let (sender, connection) = http2::Builder::new(TokioExecutor::new())
            .timer(TokioTimer::new())
            .keep_alive_interval(PING_INTERVAL)
            .keep_alive_timeout(PING_TIMEOUT)
            .adaptive_window(true)
            .handshake(TokioIo::new(stream))
            .await
            .map_err(HttpError::from)?;
        let connection = ServiceTask::spawn("controller connection", |stop| async move {
            tokio::select! {
                () = stop.cancelled() => {}
                _ = connection => {}
            }
            Ok(())
        });
        let open = Open {
            target,
            traffic,
            sender,
            _connection: Arc::new(connection),
        };
        let mut state = sync::lock(&self.shared.state);
        // The certificate may have been renewed while this connected.
        if state.certificate.as_deref() == credentials.map(|credentials| credentials.certificate) {
            state.open.push(open.clone());
        }
        Ok(open)
    }
}

pub const HTTP2: &[u8] = b"h2";

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};

    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_controller_that_fell_silent_is_tried_last_until_it_answers() -> Result {
        let mut known = Vec::new();
        for port in 7001..=7003 {
            let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
            known.push(Controller::Remote(address.try_into()?));
        }

        let (first, second, third) = (known[0], known[1], known[2]);
        let mut state = State::default();
        assert_eq!(state.order(known.clone()), [first, second, third]);

        state.fell_silent(first);
        assert_eq!(state.order(known.clone()), [second, third, first]);

        state.leader = Some(third);
        assert_eq!(state.order(known.clone()), [third, second, third, first]);

        state.answered(first);
        assert_eq!(state.order(known), [third, first, second, third]);
        Ok(())
    }
}
