use std::{sync::Arc, time::Duration};

use axum::{
    body::{self, Body},
    extract::{Path, RawQuery, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode},
    response::Response,
};
use capsid_error::{Error, Result};
use capsid_host::{net::hop, with_deadline};
use capsid_model::script::SCRIPT_HEADER;
use capsid_protocol::guest::PATH_PREFIX;

use crate::{
    api::{ApiReply, ApiRequest, MAX_API_REQUEST_BYTES},
    gateway::Context,
};

// How long the leader has to answer a script's request to the API.
const API_TIMEOUT: Duration = Duration::from_secs(30);

// The request headers a script's call passes on: the project it selects, its
// request ID, and what its body is. A bearer is never passed, since the
// script acts with its own roles.
fn forwarded(name: &str) -> bool {
    name == "content-type"
        || name == "accept"
        || (name.starts_with("x-capsid-") && name != SCRIPT_HEADER)
}

// A script's request to the project API, which only a script host sends,
// naming the script in `SCRIPT_HEADER`.
pub(crate) async fn forward(
    State(context): State<Arc<Context>>,
    method: Method,
    Path(path): Path<String>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let instance = &context.attempt.instance;
    if !instance.script_host {
        return Err(Error::denied("only a script host calls the project API"));
    }

    let script = headers
        .get(SCRIPT_HEADER)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| Error::invalid(format!("a request names its script in {SCRIPT_HEADER}")))?
        .to_owned();
    let body = body::to_bytes(body, MAX_API_REQUEST_BYTES)
        .await
        .map_err(|error| {
            Error::invalid("request body exceeds its size limit").with_source(error)
        })?;
    let path = match query {
        Some(query) => format!("{PATH_PREFIX}/{path}?{query}"),
        None => format!("{PATH_PREFIX}/{path}"),
    };
    let headers = headers
        .iter()
        .filter(|(name, _)| forwarded(name.as_str()))
        .filter_map(|(name, value)| Some((name.as_str().to_owned(), value.to_str().ok()?.to_owned())))
        .collect();
    let gateway = &context.gateway;
    let session = (*gateway.session.borrow())
        .ok_or_else(|| Error::busy("the worker has no connection to a controller"))?;
    let request = ApiRequest {
        session,
        instance: instance.id,
        attempt: instance.attempt,
        script,
        method: method.as_str().to_owned(),
        path,
        headers,
        body: body.to_vec(),
    };
    let reply = with_deadline(API_TIMEOUT, "project API", gateway.link.call(&request)).await??;
    response(reply)
}

fn response(reply: ApiReply) -> Result<Response> {
    let status = StatusCode::from_u16(reply.status)
        .map_err(|error| Error::internal("the API answered an invalid status").with_source(error))?;
    let mut response = Response::new(Body::from(reply.body));
    *response.status_mut() = status;
    for (name, value) in reply.headers {
        if hop::is_hop_by_hop(&name) || name == "content-length" {
            continue;
        }

        if let (Ok(name), Ok(value)) = (
            HeaderName::try_from(name),
            HeaderValue::try_from(value),
        ) {
            response.headers_mut().append(name, value);
        }
    }
    Ok(response)
}
