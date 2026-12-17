use std::sync::Mutex;

use capsid_core::sync::lock;
use capsid_model::{NodeId, api, durable::METHOD_HEADER};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    Request, Response,
    body::Bytes,
    client::conn::http1::{self, SendRequest},
    header::{CONTENT_TYPE, HOST, HeaderName, HeaderValue},
};
use hyper_util::rt::TokioIo;

use crate::{
    Client, Error, Result,
    client::Endpoint,
    exchange::{self, MAX_REPLY_BYTES},
};

const MAX_IDLE: usize = 16;

// The headers of a request that reach the daemon; the client adds its own.
// The method header names the method of a durable that a fetch calls.
const FORWARDED: [HeaderName; 2] = [CONTENT_TYPE, HeaderName::from_static(METHOD_HEADER)];

// Passes requests on to the daemon with the client's credentials and project,
// on connections that it uses again.
pub struct Forwarder {
    client: Client,
    idle: Mutex<Vec<SendRequest<Full<Bytes>>>>,
}

impl Forwarder {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            idle: Mutex::default(),
        }
    }

    pub async fn forward(&self, request: Request<Bytes>) -> Result<Response<Full<Bytes>>> {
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
            lock(&self.idle).clear();
            attempt += 1;
        }
    }

    async fn send(&self, request: &Request<Bytes>) -> Result<Response<Full<Bytes>>> {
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
            let (parts, body) = response.into_parts();
            let bytes = Limited::new(body, MAX_REPLY_BYTES)
                .collect()
                .await
                .map_err(|error| Error::internal("daemon reply body failed").with_source(error))?
                .to_bytes();
            let mut idle = lock(&self.idle);
            if !sender.is_closed() && idle.len() < MAX_IDLE {
                idle.push(sender);
            }
            return Ok(Response::from_parts(parts, Full::new(bytes)));
        }
    }

    fn take(&self) -> Option<SendRequest<Full<Bytes>>> {
        let mut idle = lock(&self.idle);
        while let Some(sender) = idle.pop() {
            if sender.is_ready() {
                return Some(sender);
            }
        }
        None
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
                .uri(request.uri().clone())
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
