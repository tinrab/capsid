use std::{net::IpAddr, time::Duration};

use axum::{
    Extension, Router,
    body::{self, Body},
    http::{self, header},
};
use capsid_client::Attachment;
use capsid_cluster::project_api::{Answer, ApiCaller, ProjectApi, Serving};
use capsid_error::{Error, Result};
use capsid_guest_gateway::api::{ApiReply, ApiRequest, MAX_API_RESPONSE_BYTES};
use capsid_host::with_deadline;
use capsid_protocol::guest::PATH_PREFIX;
use hyper::service::Service;
use hyper_util::service::TowerToHyperService;
use tokio_util::sync::CancellationToken;

use crate::{PeerSocket, tls};

// How long the API has to finish a script's request, which also ends
// requests that follow a stream, such as logs, since a script reads no
// streams through `env.CAPSID`.
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(25);

// The API's routers for requests that workers forward: those of scripts and
// sandboxes, each of which carries what it acts as in its extensions, and the
// connections that edges open for clients on the internet, which carry a
// bearer as on the network listener. `stop` ends the connections of edges and
// sandboxes when the API stops.
pub(crate) struct Forwarded {
    router: Router,

    network: Router,

    stop: CancellationToken,
}

impl Forwarded {
    pub(crate) fn new(router: Router, network: Router, stop: CancellationToken) -> Self {
        Self {
            router,
            network,
            stop,
        }
    }

    async fn answer(&self, caller: ApiCaller, request: ApiRequest) -> Result<ApiReply> {
        // The API's routes share the guest API's version prefix.
        let versioned = request
            .path
            .strip_prefix(PATH_PREFIX)
            .is_some_and(|rest| rest.starts_with('/'));
        if !versioned {
            return Err(Error::invalid(format!(
                "a script's API path starts with {PATH_PREFIX}/"
            )));
        }

        let mut builder = http::Request::builder()
            .method(request.method.as_str())
            .uri(request.path.as_str());
        for (name, value) in &request.headers {
            builder = builder.header(name.as_str(), value.as_str());
        }

        let mut forwarded = builder
            .body(Body::from(request.body))
            .map_err(|error| Error::invalid("invalid script API request").with_source(error))?;
        forwarded.extensions_mut().insert(caller);
        let service = TowerToHyperService::new(self.router.clone());
        let Ok(response) = service.call(forwarded).await;
        let (parts, body) = response.into_parts();
        let body = with_deadline(
            RESPONSE_TIMEOUT,
            "script API response",
            body::to_bytes(body, MAX_API_RESPONSE_BYTES),
        )
        .await?
        .map_err(|error| {
            Error::invalid("the API's answer is larger than a script may read").with_source(error)
        })?;
        let headers = parts
            .headers
            .iter()
            .filter(|(name, _)| **name != header::CONTENT_LENGTH)
            .filter_map(|(name, value)| {
                Some((name.as_str().to_owned(), value.to_str().ok()?.to_owned()))
            })
            .collect();
        Ok(ApiReply {
            status: parts.status.as_u16(),
            headers,
            body: body.to_vec(),
        })
    }
}

impl ProjectApi for Forwarded {
    fn serve(&self, caller: ApiCaller, request: ApiRequest) -> Answer<'_> {
        Box::pin(self.answer(caller, request))
    }

    fn serve_edge(&self, stream: Attachment, client: IpAddr, origin: String) -> Serving {
        Box::pin(tls::serve_connection(
            stream,
            self.network.clone(),
            PeerSocket::edge(client, origin),
            self.stop.clone(),
        ))
    }

    fn serve_guest(&self, stream: Attachment, caller: ApiCaller) -> Serving {
        Box::pin(tls::serve_connection(
            stream,
            self.router.clone().layer(Extension(caller)),
            PeerSocket::forwarded(),
            self.stop.clone(),
        ))
    }
}
