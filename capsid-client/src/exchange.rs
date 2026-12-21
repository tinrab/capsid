use std::error::Error as StdError;

use capsid_model::api;
use http_body_util::{BodyExt as _, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Body, Bytes, Incoming},
    client::conn::http1,
    header::{AUTHORIZATION, HOST, UPGRADE},
    http::request,
    upgrade,
};
use hyper_util::rt::TokioIo;
use tokio::task::AbortHandle;

use crate::{Attachment, Client, Error, Result, client::Endpoint};

// What a request names when the connection says which daemon it reaches.
const DAEMON_HOST: &str = "capsid";

pub(crate) const MAX_DELEGATION_BYTES: usize = 64 * 1024;
pub(crate) const MAX_ERROR_BYTES: usize = 64 * 1024;
pub(crate) const MAX_REPLY_BYTES: usize = 8 * 1024 * 1024;

// A response together with the task that drives its connection. Dropping the
// reply, or the call that holds it, drops the connection.
pub(crate) struct Reply {
    pub(crate) response: Response<Incoming>,
    _driver: Driver,
}

struct Driver(AbortHandle);

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Client {
    // A request to the daemon that accepts a delegated reply.
    pub(crate) fn request(&self, method: Method, path: &str) -> request::Builder {
        let builder = Request::builder().method(method).uri(self.uri(path));
        let builder = self.identify(builder);
        if self.delegate.is_some() {
            builder.header(api::DELEGATION_HEADER, "1")
        } else {
            builder
        }
    }

    // Adds the host, API version, credentials, and project selection that
    // every request carries.
    pub(crate) fn identify(&self, builder: request::Builder) -> request::Builder {
        let builder = builder.header(api::VERSION_HEADER, api::VERSION);
        let builder = match &self.endpoint {
            // A sign-in file carries no bearer until its person signs in.
            Endpoint::Https(https) => {
                let builder = builder.header(HOST, https.authority().unwrap_or(DAEMON_HOST));
                match https.token() {
                    Some(token) => builder.header(AUTHORIZATION, format!("Bearer {token}")),
                    None => builder,
                }
            }
            Endpoint::Connected { token, .. } => builder
                .header(HOST, DAEMON_HOST)
                .header(AUTHORIZATION, format!("Bearer {}", token.as_str())),
            _ => builder.header(HOST, DAEMON_HOST),
        };
        match &self.project {
            Some(project) => builder.header(api::PROJECT_HEADER, project.as_str()),
            None => builder,
        }
    }

    // Sends one request on a fresh connection.
    pub(crate) async fn exchange<B>(&self, request: Request<B>) -> Result<Reply>
    where
        B: Body + Send + 'static,
        B::Data: Send,
        B::Error: Into<Box<dyn StdError + Send + Sync>>,
    {
        let stream = self.connect().await?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|error| Error::internal("daemon HTTP handshake failed").with_source(error))?;
        let driver = Driver(
            tokio::spawn(async move {
                let _ = connection.with_upgrades().await;
            })
            .abort_handle(),
        );
        let response = sender
            .send_request(request)
            .await
            .map_err(|error| Error::internal("daemon request failed").with_source(error))?;
        Ok(Reply {
            response,
            _driver: driver,
        })
    }
}

impl Reply {
    pub(crate) fn status(&self) -> StatusCode {
        self.response.status()
    }

    // Whether the daemon handed the operation to a peer worker instead of
    // answering it.
    pub(crate) fn delegated(&self) -> bool {
        self.response
            .headers()
            .get(api::DELEGATION_HEADER)
            .is_some_and(|value| value == "1")
    }

    pub(crate) async fn body(self, limit: usize) -> Result<Bytes> {
        Ok(Limited::new(self.response.into_body(), limit)
            .collect()
            .await
            .map_err(|error| Error::internal("daemon reply body failed").with_source(error))?
            .to_bytes())
    }

    pub(crate) async fn delegation(self) -> Result<Bytes> {
        if self.status() != StatusCode::ACCEPTED {
            return Err(Error::internal("invalid delegated reply status"));
        }
        self.body(MAX_DELEGATION_BYTES).await
    }

    // The error a non-success reply carries.
    pub(crate) async fn rejection(self) -> Error {
        let status = self.status();
        match self.body(MAX_ERROR_BYTES).await {
            Ok(bytes) => Error::response(status, &bytes),
            Err(error) => error,
        }
    }

    pub(crate) async fn upgraded(mut self, protocol: &'static str) -> Result<Attachment> {
        if self
            .response
            .headers()
            .get(UPGRADE)
            .is_none_or(|value| value != protocol)
        {
            return Err(Error::unsupported(
                "daemon selected an unsupported streaming protocol",
            ));
        }

        let stream = upgrade::on(&mut self.response)
            .await
            .map_err(|error| Error::internal("daemon stream upgrade failed").with_source(error))?;
        Ok(Box::new(TokioIo::new(stream)))
    }
}

// Builds a request, reporting a malformed one as an internal error.
pub(crate) fn build<B>(builder: request::Builder, body: B) -> Result<Request<B>> {
    builder
        .body(body)
        .map_err(|error| Error::internal("invalid daemon request").with_source(error))
}
