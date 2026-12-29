use std::sync::Mutex;

use capsid_core::sync::lock;
use capsid_host::net::{
    self,
    body::{self, Body},
    hop::{self, Switch, Switched},
};
use capsid_model::{api, durable::METHOD_HEADER};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    client::conn::http1::SendRequest,
    header::{CONTENT_TYPE, HeaderName},
};

use crate::{
    Client, Error, Result,
    client::{Endpoint, leader_node},
    exchange,
};

const MAX_KEPT: usize = 16;

// The headers of a request that reach the daemon; the client adds its own.
// The method header names the method of a durable that a fetch calls.
const FORWARDED: [HeaderName; 2] = [CONTENT_TYPE, HeaderName::from_static(METHOD_HEADER)];

// Passes requests on to the daemon with the client's credentials and project,
// on connections that it uses again, and gives each response as it arrives.
pub struct Forwarder {
    client: Client,

    // Connections that are ready for another request, or will be once the
    // response they carry was read.
    kept: Mutex<Vec<SendRequest<Body>>>,
}

impl Forwarder {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            kept: Mutex::default(),
        }
    }

    pub async fn forward(&self, request: Request<Bytes>) -> Result<Response<Incoming>> {
        let attempts = self.client.endpoint.attempts();
        let mut attempt = 1;
        loop {
            let response = self.send(&request).await?;
            let followed = response.headers().contains_key(api::FOLLOWER_HEADER)
                && !response.status().is_success();
            let Endpoint::Https(https) = &self.client.endpoint else {
                return Ok(response);
            };
            if !followed || attempt >= attempts {
                return Ok(response);
            }

            https.follow(leader_node(&response));
            // They lead to the controller that refused.
            lock(&self.kept).clear();
            attempt += 1;
        }
    }

    async fn send(&self, request: &Request<Bytes>) -> Result<Response<Incoming>> {
        loop {
            let reused = self.take();
            let fresh = reused.is_none();
            let mut sender = match reused {
                Some(sender) => sender,
                None => self.open().await?,
            };
            let response = match sender.try_send_request(self.copy(request)?).await {
                Ok(response) => response,
                // The daemon closed the connection while it was idle, and never
                // saw the request.
                Err(mut error) => {
                    if !fresh && error.take_message().is_some() {
                        continue;
                    }
                    // The daemon went away with the request, as a controller
                    // that crashes does; the caller may send it again, and the
                    // next connection finds a controller that answers.
                    return Err(Error::busy("daemon closed the connection before answering")
                        .with_source(error.into_error()));
                }
            };
            let mut kept = lock(&self.kept);
            if kept.len() < MAX_KEPT {
                kept.push(sender);
            }
            return Ok(response);
        }
    }

    // Sends a request that upgrades its connection, such as an interactive
    // exec, on a connection of its own, which the upgrade then keeps.
    pub async fn upgrade(
        &self,
        request: &Request<Bytes>,
        switch: Switch,
    ) -> Result<(Response<Incoming>, Option<Switched>)> {
        let mut sender = self.open().await?;
        Ok(hop::forward_upgrade(self.copy(request)?, Some(switch), &mut sender).await?)
    }

    fn take(&self) -> Option<SendRequest<Body>> {
        let mut kept = lock(&self.kept);
        kept.retain(|sender| !sender.is_closed());
        let ready = kept.iter().position(SendRequest::is_ready)?;
        Some(kept.swap_remove(ready))
    }

    async fn open(&self) -> Result<SendRequest<Body>> {
        Ok(net::handshake(self.client.connect().await?).await?)
    }

    fn copy(&self, request: &Request<Bytes>) -> Result<Request<Body>> {
        let mut builder = self.client.identify(
            Request::builder()
                .method(request.method().clone())
                .uri(self.client.uri(&request.uri().to_string())),
        );
        for name in &FORWARDED {
            if let Some(value) = request.headers().get(name) {
                builder = builder.header(name, value);
            }
        }
        exchange::build(builder, body::full(request.body().clone()))
    }
}
