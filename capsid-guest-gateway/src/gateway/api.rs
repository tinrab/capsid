use std::{sync::Arc, time::Duration};

use axum::{
    body::{self, Body},
    extract::{Path, RawQuery, Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode},
    response::Response,
};
use capsid_authority::MAX_READ_WAIT;
use capsid_cluster_protocol::{API_PROTOCOL, Route, upgrade_connect};
use capsid_error::{Error, Result};
use capsid_host::{
    net::{self, Upgrade, hop},
    with_deadline,
};
use capsid_membership::load_membership;
use capsid_model::{api::DELEGATION_HEADER, cluster::Role, script::SCRIPT_HEADER};
use capsid_protocol::guest::PATH_PREFIX;
use hyper::{client::conn::http1, header, upgrade};
use hyper_util::rt::TokioIo;
use tokio::io;

use crate::{
    api::{ApiReply, ApiRequest, ApiStream, MAX_API_REQUEST_BYTES},
    gateway::Context,
};

// How long the leader has to answer a sandbox's request to the API, after
// the longest wait of a long poll such as `/v1/events?wait_ms=`.
const API_TIMEOUT: Duration = MAX_READ_WAIT.saturating_add(Duration::from_secs(30));

// The request headers a sandbox's call passes on: the project it selects, its
// request ID, and what its body is. A bearer is never passed, since the
// sandbox acts with its workload's roles, or a script with its own; nor is a
// wish for a delegated attachment, which the leader relays instead.
fn forwarded(name: &str) -> bool {
    name == "content-type"
        || name == "accept"
        || (name.starts_with("x-capsid-") && name != SCRIPT_HEADER && name != DELEGATION_HEADER)
}

// A sandbox's request to the project API. A script host names the script it
// acts for in `SCRIPT_HEADER`; any other sandbox acts for its workload.
pub(crate) async fn forward(
    State(context): State<Arc<Context>>,
    Path(path): Path<String>,
    RawQuery(query): RawQuery,
    mut request: Request,
) -> Result<Response> {
    let instance = &context.attempt.instance;
    let script = context.script.get().cloned();
    if instance.script_host && script.is_none() {
        return Err(Error::invalid(format!(
            "a script host's request names its script in {SCRIPT_HEADER}"
        )));
    }

    let path = match query {
        Some(query) => format!("{PATH_PREFIX}/{path}?{query}"),
        None => format!("{PATH_PREFIX}/{path}"),
    };
    if let Some(protocol) = hop::take_upgrade(request.headers_mut()) {
        return stream(&context, script, path, protocol, request).await;
    }

    let (parts, body) = request.into_parts();
    let (method, headers) = (parts.method, parts.headers);
    let body = body::to_bytes(body, MAX_API_REQUEST_BYTES)
        .await
        .map_err(|error| {
            Error::invalid("request body exceeds its size limit").with_source(error)
        })?;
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

// A request that upgrades, such as an exec: the leader takes a connection
// over for it, the worker sends the request there, and once the API switches
// protocols the sandbox's connection and the leader's carry each other's
// bytes.
async fn stream(
    context: &Context,
    script: Option<String>,
    path: String,
    protocol: HeaderValue,
    mut request: Request,
) -> Result<Response> {
    let instance = &context.attempt.instance;
    let gateway = &context.gateway;
    let session = (*gateway.session.borrow())
        .ok_or_else(|| Error::busy("the worker has no connection to a controller"))?;
    let head = ApiStream {
        session,
        instance: instance.id,
        attempt: instance.attempt,
        script,
    };
    let named = protocol
        .to_str()
        .map_err(|error| Error::invalid("invalid Upgrade header").with_source(error))?
        .to_owned();
    let mut builder = net::upgrade_request(
        hyper::Request::builder()
            .method(request.method().clone())
            .uri(&path),
        &named,
    );
    for (name, value) in request.headers() {
        if forwarded(name.as_str()) {
            builder = builder.header(name, value);
        }
    }

    let upstream = builder
        .body(Body::empty())
        .map_err(|error| Error::invalid("invalid request to the API").with_source(error))?;
    let opening = async {
        let member = load_membership(&gateway.root, Role::Worker)?;
        let leader = upgrade_connect(
            &gateway.root,
            &member.cluster,
            member.credentials(),
            Route::GuestApi,
            API_PROTOCOL,
            &head,
        )
        .await?;
        let (mut sender, connection) =
            http1::handshake(TokioIo::new(leader))
                .await
                .map_err(|error| {
                    Error::internal("HTTP handshake with the leader failed").with_source(error)
                })?;
        tokio::spawn(connection.with_upgrades());
        Ok::<_, Error>(net::upgrade(&mut sender, upstream, &named).await?)
    };
    let api = match with_deadline(API_TIMEOUT, "project API", opening).await?? {
        Upgrade::Switched(api) => api,
        Upgrade::Refused(refused) => {
            let (parts, body) = refused.into_parts();
            let mut response = Response::new(Body::new(body));
            *response.status_mut() = parts.status;
            copy_headers(parts.headers, response.headers_mut());
            return Ok(response);
        }
    };

    let guest = upgrade::on(&mut request);
    tokio::spawn(async move {
        if let Ok(guest) = guest.await {
            let (mut guest, mut api) = (TokioIo::new(guest), api);
            let _ = io::copy_bidirectional(&mut guest, &mut api).await;
        }
    });
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    let headers = response.headers_mut();
    headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert(header::UPGRADE, protocol);
    Ok(response)
}

fn copy_headers(from: HeaderMap, to: &mut HeaderMap) {
    for (name, value) in &from {
        if !hop::is_hop_by_hop(name.as_str()) {
            to.append(name, value.clone());
        }
    }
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

#[cfg(test)]
mod tests {
    use capsid_model::{api::DELEGATION_HEADER, script::SCRIPT_HEADER};

    use super::forwarded;

    #[test]
    fn test_a_forward_passes_neither_a_bearer_nor_a_wish_for_delegation() {
        for (name, passed) in [
            ("content-type", true),
            ("x-capsid-project", true),
            ("x-capsid-request-id", true),
            ("authorization", false),
            ("cookie", false),
            (SCRIPT_HEADER, false),
            (DELEGATION_HEADER, false),
        ] {
            assert_eq!(forwarded(name), passed, "{name}");
        }
    }
}
