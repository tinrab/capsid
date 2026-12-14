use std::time::Duration;

use axum::{
    Router,
    body::{self, Body},
    http::{self, header},
};
use capsid_cluster::script_api::{Answer, ScriptApi, ScriptCaller};
use capsid_error::{Error, Result};
use capsid_guest_gateway::api::{ApiReply, ApiRequest, MAX_API_RESPONSE_BYTES};
use capsid_host::with_deadline;
use capsid_protocol::guest::PATH_PREFIX;
use hyper::service::Service;
use hyper_util::service::TowerToHyperService;

// How long the API has to finish a script's request, which also ends
// requests that follow a stream, such as logs, since a script reads no
// streams through `env.CAPSID`.
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(25);

// The API's router for requests that scripts' workers forward; each request
// carries the script it acts as in its extensions.
pub(crate) struct Forwarded {
    router: Router,
}

impl Forwarded {
    pub(crate) fn new(router: Router) -> Self {
        Self { router }
    }

    async fn answer(&self, caller: ScriptCaller, request: ApiRequest) -> Result<ApiReply> {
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

impl ScriptApi for Forwarded {
    fn serve(&self, caller: ScriptCaller, request: ApiRequest) -> Answer<'_> {
        Box::pin(self.answer(caller, request))
    }
}
