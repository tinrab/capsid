use std::time::Duration;

use axum::{
    Json,
    body::{self, Body, Bytes},
    extract::{Path, Query, Request},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header, request},
    response::Response,
    routing::{any, get, post},
};
use capsid_attachment::{self as attachment, Operation};
use capsid_error::{Error, Result};
use capsid_guest_gateway::durables::{self, MAX_REQUEST_BYTES, Sender};
use capsid_model::{
    access::ObjectKind,
    api::route,
    durable::{
        ClassRequest, DELETE_HEADER, Durable, DurableClass, HEADER_PREFIX, INSPECT_HEADER,
        Inspected, Inspection, Removed, SHARD_WAIT_MS, Shard, StoredKey,
    },
    script::CONTROL_PORT,
};
use hyper::{Response as HyperResponse, body::Incoming};
use serde::Deserialize;
use tokio::time::{Instant, sleep};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::durables as control,
};

// How often an activation checks whether its sandbox became ready, and a
// request to a script durable whether its shard has an owner.
const READY_POLL: Duration = Duration::from_millis(100);

const SHARD_WAIT: Duration = Duration::from_millis(SHARD_WAIT_MS);

// What the headers that clients send the API start with.
const API_HEADER_PREFIX: &str = "x-capsid-";

async fn create_class(
    state: ApiState,
    Json(request): Json<ClassRequest>,
) -> Result<Json<DurableClass>> {
    state.reply(control::CreateClass { request }).await
}

async fn list_classes(state: ApiState) -> Result<Json<Vec<DurableClass>>> {
    state.reply(control::ListClasses).await
}

async fn inspect_class(state: ApiState, Path(target): Path<String>) -> Result<Json<DurableClass>> {
    state.reply(control::GetClass { target }).await
}

async fn update_class(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ClassRequest>,
) -> Result<Json<DurableClass>> {
    state.reply(control::UpdateClass { target, request }).await
}

async fn remove_class(state: ApiState, Path(target): Path<String>) -> Result<Json<DurableClass>> {
    state.reply(control::RemoveClass { target }).await
}

async fn find_class(state: &ApiState, class: &str) -> Result<DurableClass> {
    state
        .call(control::GetClass {
            target: class.to_owned(),
        })
        .await
}

async fn shards(state: ApiState, Path(target): Path<String>) -> Result<Json<Vec<Shard>>> {
    state.reply(control::Shards { target }).await
}

async fn list(state: ApiState, Path(class): Path<String>) -> Result<Json<Vec<Durable>>> {
    state.reply(control::List { class }).await
}

// A sandbox durable with its instance, or what the host that owns a script
// durable's shard knows of its object, without waking it.
async fn inspect(
    state: ApiState,
    Path((class, key)): Path<(String, String)>,
) -> Result<Json<Inspected>> {
    let found = find_class(&state, &class).await?;
    if !found.spec.is_script() {
        let inspection = state.call(control::Get { class, key }).await?;
        return Ok(Json(Inspected::Sandbox(Box::new(inspection))));
    }

    let body = script_call(&state, &class, &key, Method::GET, INSPECT_HEADER).await?;
    let object = serde_json::from_slice(&body).map_err(|error| {
        Error::invalid("the durable's host sent an invalid inspection").with_source(error)
    })?;
    Ok(Json(Inspected::Object(object)))
}

// Keeps the sandbox up for the class's idle time and answers once it is ready,
// or when the class's ready timeout passes.
async fn activate(
    state: ApiState,
    Path((class, key)): Path<(String, String)>,
) -> Result<Json<Inspection>> {
    let timeout = find_class(&state, &class).await?.spec.ready_timeout_ms;
    let deadline = Instant::now() + Duration::from_millis(timeout);
    let mut inspection = state
        .call(control::Activate {
            class: class.clone(),
            key: key.clone(),
        })
        .await?;
    while !inspection.ready() {
        if Instant::now() >= deadline {
            return Err(not_ready(&inspection));
        }

        sleep(READY_POLL).await;
        inspection = state
            .call(control::Get {
                class: class.clone(),
                key: key.clone(),
            })
            .await?;
    }
    Ok(Json(inspection))
}

fn not_ready(inspection: &Inspection) -> Error {
    let reason = inspection
        .durable
        .blocked
        .as_deref()
        .unwrap_or("it is still starting");
    Error::timed_out(format!(
        "durable sandbox {} is not ready: {reason}",
        inspection.durable.key
    ))
}

#[derive(Deserialize)]
struct FetchQuery {
    // The path and query of the request to the durable.
    #[serde(default = "root_path")]
    path: String,
}

fn root_path() -> String {
    "/".to_owned()
}

// Sends one HTTP request to a durable and answers with its response: to the
// class port of an image class's sandbox, which starts for it, or to the
// script host that owns the shard of a script class's key. The request's
// method and body are the durable's; the class and key headers are set here.
async fn fetch(
    state: ApiState,
    Path((class, key)): Path<(String, String)>,
    Query(query): Query<FetchQuery>,
    request: Request,
) -> Result<Response> {
    if !query.path.starts_with('/') {
        return Err(Error::invalid("a durable's request path starts with /"));
    }

    let (mut parts, body) = request.into_parts();
    let limit = usize::try_from(MAX_REQUEST_BYTES)?;
    let body = body::to_bytes(body, limit).await.map_err(|error| {
        Error::invalid(format!(
            "a request to a durable holds at most {MAX_REQUEST_BYTES} bytes"
        ))
        .with_source(error)
    })?;
    parts.uri = query
        .path
        .parse()
        .map_err(|error| Error::invalid("invalid durable request path").with_source(error))?;
    remove_api_headers(&mut parts.headers);
    let found = find_class(&state, &class).await?;
    let response = if found.spec.is_script() {
        script_fetch(&state, &class, &key, parts, body, None).await?
    } else {
        sandbox_fetch(&state, &found, class, key, parts, body).await?
    };
    durables::received(response)
}

// The credentials and the API's own headers stay here; a durable's own
// headers are set or removed on the way.
fn remove_api_headers(headers: &mut HeaderMap) {
    let own: Vec<HeaderName> = headers
        .keys()
        .filter(|name| {
            *name == header::AUTHORIZATION
                || *name == header::HOST
                || name.as_str().starts_with(API_HEADER_PREFIX)
                    && !name.as_str().starts_with(HEADER_PREFIX)
        })
        .cloned()
        .collect();
    for name in own {
        headers.remove(name);
    }
}

// Sends the request to the class port of the key's sandbox, which starts for
// it.
async fn sandbox_fetch(
    state: &ApiState,
    found: &DurableClass,
    class: String,
    key: String,
    mut parts: request::Parts,
    body: Bytes,
) -> Result<HyperResponse<Incoming>> {
    let port = found
        .spec
        .port
        .ok_or_else(|| Error::corrupt(format!("image class {} has no port", found.spec.name)))?;
    durables::address(&mut parts.headers, found.id, &key, Sender::Cluster)?;
    let Json(inspection) = activate(state.clone(), Path((class, key))).await?;
    let instance = inspection
        .instance
        .ok_or_else(|| Error::conflict("the durable sandbox has no instance"))?;
    let stream = state
        .cluster
        .attachments
        .open(attachment::Target::of(&instance), Operation::Tcp { port })
        .await?;
    let request = Request::from_parts(parts, Body::from(body));
    durables::send(Box::new(stream), request).await
}

// Sends the request to the host that owns the shard of `key`, and again,
// until `SHARD_WAIT` passes, while the shard has no owner or its host answers
// that it doesn't hold it. With `marker`, the delete or inspect header, the
// host answers for the object itself instead of passing the request to its
// code.
async fn script_fetch(
    state: &ApiState,
    class: &str,
    key: &str,
    mut parts: request::Parts,
    body: Bytes,
    marker: Option<&'static str>,
) -> Result<HyperResponse<Incoming>> {
    let deadline = Instant::now() + SHARD_WAIT;
    loop {
        let (id, owner) = state
            .call(control::ScriptOwner {
                class: class.to_owned(),
                key: key.to_owned(),
            })
            .await?;
        let failure = match owner {
            None => Error::busy(format!("the shard of durable {class}/{key} has no owner")),
            Some(target) => {
                let opened = state
                    .cluster
                    .attachments
                    .open(target, Operation::Tcp { port: CONTROL_PORT })
                    .await;
                match opened {
                    Ok(stream) => {
                        durables::address(&mut parts.headers, id, key, Sender::Cluster)?;
                        if let Some(marker) = marker {
                            parts.headers.insert(marker, HeaderValue::from_static("1"));
                        }

                        let request = Request::from_parts(parts.clone(), Body::from(body.clone()));
                        let response = durables::send(Box::new(stream), request).await?;
                        if response.status() != StatusCode::MISDIRECTED_REQUEST {
                            return Ok(response);
                        }

                        Error::busy(format!("the host of durable {class}/{key} does not own it"))
                    }
                    Err(error) => error,
                }
            }
        };
        if Instant::now() + READY_POLL > deadline {
            return Err(failure);
        }

        sleep(READY_POLL).await;
    }
}

async fn restart(
    state: ApiState,
    Path((class, key)): Path<(String, String)>,
) -> Result<Json<Durable>> {
    state.reply(control::Restart { class, key }).await
}

// Removes a sandbox durable, or deletes the storage of a script durable's
// key through the host that owns its shard, which commits the deletion to
// the shard's replicas like any write.
async fn remove(
    state: ApiState,
    Path((class, key)): Path<(String, String)>,
) -> Result<Json<Removed>> {
    let found = find_class(&state, &class).await?;
    if !found.spec.is_script() {
        let durable = state.call(control::Remove { class, key }).await?;
        return Ok(Json(Removed::Sandbox(Box::new(durable))));
    }

    script_call(&state, &class, &key, Method::DELETE, DELETE_HEADER).await?;
    Ok(Json(Removed::Stored(StoredKey {
        class: found.id,
        key,
    })))
}

// Asks the host that owns the shard of `key` to answer for its object, with
// the delete or inspect header, and reads the answer.
async fn script_call(
    state: &ApiState,
    class: &str,
    key: &str,
    method: Method,
    marker: &'static str,
) -> Result<Bytes> {
    let (parts, ()) = request::Builder::new()
        .method(method)
        .uri("/")
        .body(())
        .map_err(|error| {
            Error::internal("a request to a durable's host failed").with_source(error)
        })?
        .into_parts();
    let response = script_fetch(state, class, key, parts, Bytes::new(), Some(marker)).await?;
    let status = response.status();
    let limit = usize::try_from(MAX_REQUEST_BYTES)?;
    let body = body::to_bytes(Body::new(response.into_body()), limit)
        .await
        .map_err(|error| Error::busy("the durable's host broke off").with_source(error))?;
    if status != StatusCode::OK {
        return Err(Error::response(status, &body));
    }
    Ok(body)
}

// A sandbox is reached through its class, which grants cover.
pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::DURABLE_CLASSES,
            collection(ObjectKind::Durable),
            get(list_classes).post(create_class),
        )
        .route(
            route::DURABLE_CLASS,
            record(ObjectKind::Durable),
            get(inspect_class),
        )
        .route(
            route::DURABLE_CLASS_UPDATE,
            record(ObjectKind::Durable),
            post(update_class),
        )
        .route(
            route::DURABLE_CLASS_REMOVE,
            record(ObjectKind::Durable),
            post(remove_class),
        )
        .route(
            route::DURABLE_CLASS_SHARDS,
            record(ObjectKind::Durable),
            get(shards),
        )
        .route(route::DURABLES, record(ObjectKind::Durable), get(list))
        .route(route::DURABLE, record(ObjectKind::Durable), get(inspect))
        .route(
            route::DURABLE_ACTIVATE,
            record(ObjectKind::Durable),
            post(activate),
        )
        .route(
            route::DURABLE_RESTART,
            record(ObjectKind::Durable),
            post(restart),
        )
        .route(
            route::DURABLE_REMOVE,
            record(ObjectKind::Durable),
            post(remove),
        )
        .route(
            route::DURABLE_FETCH,
            record(ObjectKind::Durable).act(),
            any(fetch),
        )
}

#[cfg(test)]
mod tests {
    use capsid_model::{api::PROJECT_HEADER, durable::METHOD_HEADER};

    use super::*;

    #[test]
    fn test_a_fetch_keeps_only_the_durables_headers() {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("authorization", "Bearer secret"),
            ("host", "api.example"),
            (PROJECT_HEADER, "acme"),
            (METHOD_HEADER, "join"),
            ("x-room", "lobby"),
        ] {
            headers.insert(
                HeaderName::from_static(name),
                HeaderValue::from_static(value),
            );
        }
        remove_api_headers(&mut headers);
        let mut kept: Vec<&str> = headers.keys().map(HeaderName::as_str).collect();
        kept.sort_unstable();
        assert_eq!(kept, [METHOD_HEADER, "x-room"]);
    }
}
