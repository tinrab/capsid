use std::sync::Arc;

use axum::{
    body::{self, Body, Bytes},
    extract::{Path, Request, State},
    http::{HeaderValue, StatusCode, Uri, request::Parts},
    response::{IntoResponse as _, Response},
};
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_host::net::hop;
use capsid_model::{
    DURABLE_KEY, DurableClassId, Name,
    durable::{FAILURE_HEADER, ObjectCall, SHARD_WAIT_MS},
};
use tokio::time::{self, Duration, Instant};

use crate::{
    GuestOperation, Reach,
    durables::{self, Sender},
    gateway::{Context, authority},
};

// As much as a script host takes in a request.
const MAX_BODY_BYTES: u64 = 32 * MIB;

// How long a call waits before it tries a moving shard again.
const RETRY_INTERVAL: Duration = Duration::from_millis(200);

const SHARD_WAIT: Duration = Duration::from_millis(SHARD_WAIT_MS);

// How long a request waits for the sandbox of an image class's key to start.
const READY_WAIT: Duration = Duration::from_secs(120);

pub(crate) async fn call(
    State(context): State<Arc<Context>>,
    Path((class, key)): Path<(String, String)>,
    request: Request,
) -> Response {
    marked(reach(&context, &class, key, "", request).await)
}

pub(crate) async fn call_path(
    State(context): State<Arc<Context>>,
    Path((class, key, path)): Path<(String, String, String)>,
    request: Request,
) -> Response {
    marked(reach(&context, &class, key, &path, request).await)
}

// A script host names a class of its project by ID, as its catalog lists
// them; any other instance names one that its spec's `durables` lists.
async fn reach(
    context: &Context,
    class: &str,
    key: String,
    path: &str,
    request: Request,
) -> Result<Response> {
    DURABLE_KEY.validate(&key)?;
    let (parts, body) = request.into_parts();
    let request = Prepared::create(parts, body, path).await?;
    if context.attempt.instance.script_host {
        let class = class.parse::<DurableClassId>().map_err(|error| {
            Error::invalid("a script host names a durable class by ID").with_source(error)
        })?;
        return forward(context, class, key, request).await;
    }

    let name = Name::create(class)?;
    let deadline = Instant::now() + READY_WAIT;
    loop {
        let operation = GuestOperation::Durable {
            class: name.clone(),
            key: key.clone(),
        };
        match Reach::try_from(authority(context, operation).await?)? {
            Reach::Script { class } => return forward(context, class, key, request).await,
            Reach::Sandbox { node, call } => {
                // A sandbox that moved since is reached again at its new
                // place.
                match context
                    .gateway
                    .owners
                    .open_sandbox(node, call.clone())
                    .await
                {
                    Ok(stream) => {
                        let mut parts = request.parts.clone();
                        durables::address(&mut parts.headers, call.class, &key, Sender::Cluster)?;
                        let request = Request::from_parts(parts, Body::from(request.body.clone()));
                        let response = durables::send(stream, request).await?;
                        let (mut parts, incoming) = response.into_parts();
                        hop::strip(&mut parts.headers)?;
                        return Ok(Response::from_parts(parts, Body::new(incoming)));
                    }
                    Err(error) if Instant::now() + RETRY_INTERVAL > deadline => {
                        return Err(error);
                    }
                    Err(_) => {}
                }
            }
            Reach::Starting { blocked } => {
                if Instant::now() + RETRY_INTERVAL > deadline {
                    return Err(Error::timed_out(format!(
                        "durable {name}/{key} is not ready: {}",
                        blocked.as_deref().unwrap_or("it is still starting")
                    )));
                }
            }
        }

        time::sleep(RETRY_INTERVAL).await;
    }
}

// A request to a durable, with its body kept so that it can be sent again
// while the durable is moving.
struct Prepared {
    parts: Parts,
    body: Bytes,
}

impl Prepared {
    async fn create(mut parts: Parts, body: Body, path: &str) -> Result<Self> {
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
        Ok(Self { parts, body })
    }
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

// Sends a request to an object of a script class of the instance's
// project, at the owner of the key's shard, on this worker or another. A
// shard that is moving, or whose owner answers that it no longer holds it,
// is tried again until `SHARD_WAIT` passes.
async fn forward(
    context: &Context,
    class: DurableClassId,
    key: String,
    request: Prepared,
) -> Result<Response> {
    let instance = &context.attempt.instance;
    let Prepared { mut parts, body } = request;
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
