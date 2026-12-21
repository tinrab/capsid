use std::sync::Mutex;

use capsid_core::sync::lock;
use capsid_model::{NodeId, api, durable::METHOD_HEADER};
use http_body_util::Full;
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    client::conn::http1::{self, SendRequest},
    header::{CONNECTION, CONTENT_TYPE, HOST, HeaderName, HeaderValue, UPGRADE},
};
use hyper_util::rt::TokioIo;

use crate::{
    Client, Error, Result,
    client::{Endpoint, header_error},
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
    kept: Mutex<Vec<SendRequest<Full<Bytes>>>>,
}

impl Forwarder {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            kept: Mutex::default(),
        }
    }

    pub async fn forward(&self, request: Request<Bytes>) -> Result<Response<Incoming>> {
        let attempts = match &self.client.endpoint {
            Endpoint::Https(https) => https.servers(),
            _ => 1,
        };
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

            let leader = response
                .headers()
                .get(api::LEADER_NODE_HEADER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<NodeId>().ok());
            https.follow(leader);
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
    pub async fn upgrade(&self, request: &Request<Bytes>) -> Result<Response<Incoming>> {
        let protocol = request
            .headers()
            .get(UPGRADE)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| Error::invalid("an upgrade names its protocol"))?;
        let mut upgraded = self.copy(request)?;
        let headers = upgraded.headers_mut();
        headers.insert(CONNECTION, HeaderValue::from_static("upgrade"));
        headers.insert(
            UPGRADE,
            HeaderValue::from_str(protocol).map_err(header_error)?,
        );
        let stream = self.client.connect().await?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|error| Error::internal("daemon HTTP handshake failed").with_source(error))?;
        tokio::spawn(connection.with_upgrades());
        sender.send_request(upgraded).await.map_err(|error| {
            Error::busy("daemon closed the connection before answering").with_source(error)
        })
    }

    fn take(&self) -> Option<SendRequest<Full<Bytes>>> {
        let mut kept = lock(&self.kept);
        kept.retain(|sender| !sender.is_closed());
        let ready = kept.iter().position(SendRequest::is_ready)?;
        Some(kept.swap_remove(ready))
    }

    async fn open(&self) -> Result<SendRequest<Full<Bytes>>> {
        let stream = self.client.connect().await?;
        let (sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|error| Error::internal("daemon HTTP handshake failed").with_source(error))?;
        // It ends with the sender.
        tokio::spawn(connection);
        Ok(sender)
    }

    fn copy(&self, request: &Request<Bytes>) -> Result<Request<Full<Bytes>>> {
        let mut builder = self.client.identify(
            Request::builder()
                .method(request.method().clone())
                .uri(self.client.uri(&request.uri().to_string()))
                .header(HOST, HeaderValue::from_static("capsid")),
        );
        for name in &FORWARDED {
            if let Some(value) = request.headers().get(name) {
                builder = builder.header(name, value);
            }
        }
        exchange::build(builder, Full::new(request.body().clone()))
    }
}
