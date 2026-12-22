use std::{convert::Infallible, sync::Arc, time::Duration};

use capsid_core::{ErrorReport, diagnostic::Repeated};
use capsid_model::{
    DurableClassId,
    durable::{CLASS_HEADER, DELETE_HEADER, FAILURE_HEADER, INSPECT_HEADER, KEY_HEADER},
    script::SCRIPT_HEADER,
};
use capsid_protocol::guest::HANGUP_HEADER;
use hyper::{
    Request, Response, StatusCode,
    body::Incoming,
    header::{self, HeaderName, HeaderValue},
    server::conn::http1,
    service::service_fn,
    upgrade::{self, OnUpgrade},
};
use hyper_util::rt::TokioIo;
use tokio::{net::TcpListener, time};
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;

use crate::{
    body::{Body, Upload},
    catalog::{Catalog, Target},
    connection,
    error::Result,
    executor::Job,
    invocation::{Answer, Event, Failure, HttpRequest, HttpResponse, ObjectEvent, Record, failure},
    sockets::{SOCKET_HEADER, parse_id},
};

// How long the host waits after a failed accept, such as while it is out of
// file descriptors.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

// Headers that route a request on this host and never reach a script.
const ROUTING: [&str; 6] = [
    SCRIPT_HEADER,
    CLASS_HEADER,
    KEY_HEADER,
    DELETE_HEADER,
    INSPECT_HEADER,
    HANGUP_HEADER,
];

// The one WebSocket version (RFC 6455).
const WEBSOCKET_VERSION: &str = "13";

// Headers that describe one connection and never pass between a script and
// its client.
const HOP_BY_HOP: [&str; 7] = [
    "connection",
    "keep-alive",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

type Reply = Response<Body>;

// Serves the control port. A request names its script in the script header,
// which edges and `capsid script fetch` set, or an object by its class and key
// in the durable headers, which the worker sets.
pub(crate) async fn serve(listener: TcpListener, catalog: Arc<Catalog>) {
    let mut refused = Repeated::default();
    loop {
        let accepted = listener.accept().await;
        refused.update(
            "capsid-isolate: accepting a connection failed",
            accepted
                .as_ref()
                .err()
                .map(|error| error.report().to_string()),
        );
        let Ok((stream, _)) = accepted else {
            time::sleep(ACCEPT_RETRY_DELAY).await;
            continue;
        };
        let catalog = Arc::clone(&catalog);
        tokio::spawn(async move {
            let service = service_fn(move |request| {
                let catalog = Arc::clone(&catalog);
                async move { Ok::<_, Infallible>(handle(&catalog, request).await) }
            });
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .with_upgrades()
                .await;
        });
    }
}

fn plain(status: StatusCode, message: &str) -> Reply {
    let mut reply = Response::new(Body::from(format!("{message}\n")));
    *reply.status_mut() = status;
    reply.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    reply
}

async fn handle(catalog: &Arc<Catalog>, request: Request<Incoming>) -> Reply {
    // A caller of an object tells Capsid's answers from the object's own.
    let durable = request.headers().contains_key(CLASS_HEADER);
    match respond(catalog, request).await {
        Ok(reply) => reply,
        Err((status, message)) => {
            let mut reply = plain(status, &message);
            if durable {
                reply
                    .headers_mut()
                    .insert(FAILURE_HEADER, HeaderValue::from_static("1"));
            }
            reply
        }
    }
}

async fn respond(catalog: &Arc<Catalog>, request: Request<Incoming>) -> Result<Reply, Failure> {
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    if let Some((class, key)) = durable(&request)? {
        return respond_durable(catalog, request, host.as_deref(), class, &key).await;
    }

    let Target { name, active } = target(catalog, &request)?;
    let active = active.ok_or_else(|| {
        failure(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("script {name} has no version loaded yet"),
        )
    })?;
    if let Some(reason) = catalog.refused() {
        Record::refused(&name, &active, &reason, None).print();
        return Err(failure(StatusCode::TOO_MANY_REQUESTS, reason));
    }

    let version = catalog.version(active.clone()).await.map_err(|error| {
        failure(
            StatusCode::BAD_GATEWAY,
            format!("script {name} could not be loaded: {}", error.report()),
        )
    })?;
    let event = Event::Fetch(incoming(request, host.as_deref().unwrap_or(&name)));
    let wall = Duration::from_millis(version.limits.wall_ms);
    let answer = catalog
        .invoke(wall, |reply| Job::Invoke {
            version,
            event,
            reply,
        })
        .await?;
    answered(&format!("script {name}"), answer)
}

// Deletes, inspects, or sends a request to the object `key` of `class`,
// and switches the connection to a socket the object accepts.
async fn respond_durable(
    catalog: &Arc<Catalog>,
    mut request: Request<Incoming>,
    host: Option<&str>,
    class: DurableClassId,
    key: &str,
) -> Result<Reply, Failure> {
    let name = format!("durable {class}/{key}");
    if request.headers().contains_key(DELETE_HEADER) {
        let answer = catalog.durable(class, key, ObjectEvent::Delete).await?;
        return answered(&name, answer);
    }

    if request.headers().contains_key(INSPECT_HEADER) {
        let state = catalog.inspect(class, key).await?;
        let body = serde_json::to_vec(&state)
            .map_err(|error| failure(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
        let mut reply = Response::new(Body::from(body));
        reply.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        return Ok(reply);
    }

    let socket_key = websocket_key(&request)?;
    let upgrade = socket_key.as_ref().map(|_| upgrade::on(&mut request));
    let mut request = incoming(request, host.unwrap_or("durable"));
    // The object sees that the client asked for a socket.
    if socket_key.is_some() {
        request
            .headers
            .push((header::UPGRADE.as_str().to_owned(), "websocket".to_owned()));
    }

    let answer = catalog
        .durable(class, key, ObjectEvent::Fetch(request))
        .await?;
    match answer {
        Answer::Response(response)
            if response.status == StatusCode::SWITCHING_PROTOCOLS.as_u16() =>
        {
            switched(catalog, class, key, &response, socket_key, upgrade)
        }
        answer => answered(&name, answer),
    }
}

// The object a request on the control port names, by its class's ID and its
// key, when it names one.
fn durable(request: &Request<Incoming>) -> Result<Option<(DurableClassId, String)>, Failure> {
    let header = |name: &str| {
        request
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    };
    match (header(CLASS_HEADER), header(KEY_HEADER)) {
        (Some(class), Some(key)) => {
            let class = class.parse().map_err(|error| {
                failure(
                    StatusCode::BAD_REQUEST,
                    format!("{CLASS_HEADER} holds a durable class ID: {error}"),
                )
            })?;
            Ok(Some((class, key)))
        }
        (None, None) => Ok(None),
        _ => Err(failure(
            StatusCode::BAD_REQUEST,
            format!(
                "a request to a durable names its class in {CLASS_HEADER} and its key in {KEY_HEADER}"
            ),
        )),
    }
}

// The key of a client's WebSocket upgrade, when it asks for one.
fn websocket_key(request: &Request<Incoming>) -> Result<Option<String>, Failure> {
    let headers = request.headers();
    let asked = headers
        .get(header::UPGRADE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("websocket"));
    if !asked {
        return Ok(None);
    }

    let version = headers
        .get(header::SEC_WEBSOCKET_VERSION)
        .and_then(|value| value.to_str().ok());
    let key = headers
        .get(header::SEC_WEBSOCKET_KEY)
        .and_then(|value| value.to_str().ok());
    match (version, key) {
        (Some(WEBSOCKET_VERSION), Some(key)) => Ok(Some(key.to_owned())),
        _ => Err(failure(
            StatusCode::BAD_REQUEST,
            format!("a WebSocket upgrade names version {WEBSOCKET_VERSION} and a key"),
        )),
    }
}

// Switches the connection to the socket the object accepted, and serves the
// socket once the client's upgrade finishes.
fn switched(
    catalog: &Arc<Catalog>,
    class: DurableClassId,
    key: &str,
    response: &HttpResponse,
    socket_key: Option<String>,
    upgrade: Option<OnUpgrade>,
) -> Result<Reply, Failure> {
    let id = response
        .headers
        .iter()
        .find(|(name, _)| name == SOCKET_HEADER)
        .and_then(|(_, value)| parse_id(value));
    let (Some(id), Some(socket_key), Some(upgrade)) = (id, socket_key, upgrade) else {
        return Err(failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "durable {class}/{key} answered 101 without accepting the socket of a WebSocket upgrade"
            ),
        ));
    };
    let attached = catalog.sockets.attach(id, class, key).ok_or_else(|| {
        failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("durable {class}/{key} answered with a socket it did not accept"),
        )
    })?;
    let mut reply = Response::new(Body::default());
    *reply.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    for (name, value) in &response.headers {
        if HOP_BY_HOP.contains(&name.as_str()) || name == "content-length" || name == SOCKET_HEADER
        {
            continue;
        }

        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            reply.headers_mut().append(name, value);
        }
    }

    // no-slop-allow: no-discarded-error -- the accept key is base64, always a valid header value
    let accept = HeaderValue::from_str(&derive_accept_key(socket_key.as_bytes()))
        .map_err(|_| failure(StatusCode::BAD_REQUEST, "invalid WebSocket key"))?;
    let headers = reply.headers_mut();
    headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    headers.insert(header::SEC_WEBSOCKET_ACCEPT, accept);
    tokio::spawn(connection::serve(
        Arc::clone(catalog),
        class,
        key.to_owned(),
        id,
        upgrade,
        attached,
    ));
    Ok(reply)
}

// The script that a request names.
fn target(catalog: &Catalog, request: &Request<Incoming>) -> Result<Target, Failure> {
    let name = request
        .headers()
        .get(SCRIPT_HEADER)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            failure(
                StatusCode::BAD_REQUEST,
                format!("a request names its script in {SCRIPT_HEADER}"),
            )
        })?;
    catalog
        .named(name)
        .ok_or_else(|| failure(StatusCode::NOT_FOUND, format!("script {name} not found")))
}

// The request a script or an object receives for `request`, addressed to
// `host`.
fn incoming(request: Request<Incoming>, host: &str) -> HttpRequest {
    let (parts, body) = request.into_parts();
    let headers = parts
        .headers
        .iter()
        .filter(|(header, _)| {
            !ROUTING.contains(&header.as_str()) && !HOP_BY_HOP.contains(&header.as_str())
        })
        .map(|(header, value)| {
            (
                header.as_str().to_owned(),
                String::from_utf8_lossy(value.as_bytes()).into_owned(),
            )
        })
        .collect();
    let path = parts.uri.path_and_query().map_or("/", |path| path.as_str());
    HttpRequest {
        method: parts.method.as_str().to_owned(),
        url: format!("http://{host}{path}"),
        headers,
        body: Body::stream(Upload::new(body)),
    }
}

// The reply to the client of `name` for how its invocation ended.
fn answered(name: &str, answer: Answer) -> Result<Reply, Failure> {
    answer.into_reply(name).map(forwarded)
}

fn forwarded(response: HttpResponse) -> Reply {
    let whole = matches!(response.body, Body::Whole(_));
    let mut reply = Response::new(response.body);
    *reply.status_mut() =
        StatusCode::from_u16(response.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    for (name, value) in response.headers {
        // The length of a whole body is that of its bytes.
        if HOP_BY_HOP.contains(&name.as_str()) || (whole && name == "content-length") {
            continue;
        }

        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(&value),
        ) {
            reply.headers_mut().append(name, value);
        }
    }
    reply
}
