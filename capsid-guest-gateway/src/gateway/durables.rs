use std::sync::Arc;

use axum::{
    body::{self, Body},
    extract::{Path, Request, State},
    http::{HeaderValue, StatusCode, Uri},
    response::{IntoResponse as _, Response},
};
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_host::net::hop;
use capsid_model::{
    DURABLE_KEY, DurableClassId,
    durable::{FAILURE_HEADER, ObjectCall, SHARD_WAIT_MS},
};
use tokio::time::{self, Duration, Instant};

use crate::{
    durables::{self, Sender},
    gateway::Context,
};

// As much as a script host takes in a request.
const MAX_BODY_BYTES: u64 = 32 * MIB;

// How long a call waits before it tries a moving shard again.
const RETRY_INTERVAL: Duration = Duration::from_millis(200);

const SHARD_WAIT: Duration = Duration::from_millis(SHARD_WAIT_MS);

pub(crate) async fn call(
    State(context): State<Arc<Context>>,
    Path((class, key)): Path<(DurableClassId, String)>,
    request: Request,
) -> Response {
    marked(forward(&context, class, key, "", request).await)
}

pub(crate) async fn call_path(
    State(context): State<Arc<Context>>,
    Path((class, key, path)): Path<(DurableClassId, String, String)>,
    request: Request,
) -> Response {
    marked(forward(&context, class, key, &path, request).await)
}

// The object's response, or Capsid's reason for none, marked as such.
fn marked(result: Result<Response>) -> Response {
    result.unwrap_or_else(|error| {
        let mut response = error.into_response();
        response
            .headers_mut()
            .insert(FAILURE_HEADER, HeaderValue::from_static("1"));
        response
    })
}

// Sends a script host's request to an object of a class of its project, at
// the owner of the key's shard, on this worker or another. A shard that is
// moving, or whose owner answers that it no longer holds it, is tried again
// until `SHARD_WAIT` passes; the body is kept for that.
async fn forward(
    context: &Context,
    class: DurableClassId,
    key: String,
    path: &str,
    request: Request,
) -> Result<Response> {
    let instance = &context.attempt.instance;
    if !instance.spec.script_host {
        return Err(Error::denied("only script hosts call durables"));
    }

    DURABLE_KEY.validate(&key)?;
    let (mut parts, body) = request.into_parts();
    let limit = usize::try_from(MAX_BODY_BYTES)?;
    let body = body::to_bytes(body, limit).await.map_err(|error| {
        Error::invalid(format!(
            "a request to a durable holds at most {MAX_BODY_BYTES} bytes"
        ))
        .with_source(error)
    })?;
    let target = match parts.uri.query() {
        Some(query) => format!("/{path}?{query}"),
        None => format!("/{path}"),
    };
    parts.uri = target
        .parse::<Uri>()
        .map_err(|error| Error::invalid("invalid durable request path").with_source(error))?;
    durables::address(&mut parts.headers, class, &key, Sender::Cluster)?;

    let deadline = Instant::now() + SHARD_WAIT;
    loop {
        let route = context
            .gateway
            .shards
            .calling(instance.project, class, &key)?;
        let failure = match route.owner {
            None => Error::busy(format!(
                "shard {} of durable class {class} has no owner",
                route.shard
            )),
            Some(owner) => {
                let call = ObjectCall {
                    class,
                    key: key.clone(),
                    shard: route.shard,
                    generation: route.generation,
                };
                match context.gateway.owners.open(owner, call).await {
                    Ok(stream) => {
                        let request = Request::from_parts(parts.clone(), Body::from(body.clone()));
                        // Once sent, a request may have run, so only a refusal
                        // is tried again.
                        let response = durables::send(stream, request).await?;
                        if response.status() == StatusCode::MISDIRECTED_REQUEST {
                            // The owner's host has not learned that the shard
                            // is its own yet, or that it is no longer.
                            Error::busy(format!(
                                "the host of durable {class}/{key} does not own it"
                            ))
                        } else {
                            let (mut parts, incoming) = response.into_parts();
                            hop::strip(&mut parts.headers)?;
                            return Ok(Response::from_parts(parts, Body::new(incoming)));
                        }
                    }
                    Err(error) => error,
                }
            }
        };
        if Instant::now() + RETRY_INTERVAL > deadline {
            return Err(failure);
        }

        time::sleep(RETRY_INTERVAL).await;
    }
}
