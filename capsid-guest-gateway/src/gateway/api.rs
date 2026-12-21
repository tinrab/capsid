use std::{sync::Arc, time::Duration};

use axum::{
    body::{self, Body},
    extract::{Path, RawQuery, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode},
    response::Response,
};
use capsid_authority::MAX_READ_WAIT;
use capsid_error::{Error, Result};
use capsid_host::{net::hop, with_deadline};
use capsid_model::script::SCRIPT_HEADER;
use capsid_protocol::guest::PATH_PREFIX;

use crate::{
    api::{ApiReply, ApiRequest, MAX_API_REQUEST_BYTES},
    gateway::Context,
};

// How long the leader has to answer a sandbox's request to the API, after
// the longest wait of a long poll such as `/v1/events?wait_ms=`.
const API_TIMEOUT: Duration = MAX_READ_WAIT.saturating_add(Duration::from_secs(30));

// The request headers a sandbox's call passes on: the project it selects, its
// request ID, and what its body is. A bearer is never passed, since the
// sandbox acts with its workload's roles, or a script with its own.
fn forwarded(name: &str) -> bool {
    name == "content-type"
        || name == "accept"
        || (name.starts_with("x-capsid-") && name != SCRIPT_HEADER)
}

// A sandbox's request to the project API. A script host names the script it
// acts for in `SCRIPT_HEADER`; any other sandbox acts for its workload.
pub(crate) async fn forward(
    State(context): State<Arc<Context>>,
    method: Method,
    Path(path): Path<String>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let instance = &context.attempt.instance;
    let script = context.script.get().cloned();
    if instance.script_host && script.is_none() {
        return Err(Error::invalid(format!(
            "a script host's request names its script in {SCRIPT_HEADER}"
        )));
    }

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
        .filter_map(|(name, value)| {
            Some((name.as_str().to_owned(), value.to_str().ok()?.to_owned()))
        })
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
    let status = StatusCode::from_u16(reply.status).map_err(|error| {
        Error::internal("the API answered an invalid status").with_source(error)
    })?;
    let mut response = Response::new(Body::from(reply.body));
    *response.status_mut() = status;
    for (name, value) in reply.headers {
        if hop::is_hop_by_hop(&name) || name == "content-length" {
            continue;
        }

        if let (Ok(name), Ok(value)) = (HeaderName::try_from(name), HeaderValue::try_from(value)) {
            response.headers_mut().append(name, value);
        }
    }
    Ok(response)
}
