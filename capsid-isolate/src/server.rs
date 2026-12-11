use std::{convert::Infallible, sync::Arc, time::Duration};

use capsid_core::ErrorReport;
use capsid_model::{
    DurableClassId,
    durable::{CLASS_HEADER, FAILURE_HEADER, KEY_HEADER},
    script::SCRIPT_HEADER,
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header::{self, HeaderName, HeaderValue},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

use crate::{
    catalog::{Catalog, Target},
    error::Result,
    executor::Job,
    invocation::{Answer, Event, Failure, HttpRequest, HttpResponse, Record, failure},
};

// The largest request body a script receives.
const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;

// Headers that route a request on this host and never reach a script.
const ROUTING: [&str; 3] = [SCRIPT_HEADER, CLASS_HEADER, KEY_HEADER];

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

type Reply = Response<Full<Bytes>>;

#[derive(Debug, Clone, Copy)]
pub(crate) enum Port {
    // Routes a request by its host and path.
    Published,

    // Takes the script's name from the script header, which `capsid script
    // fetch` sets, or an object's class and key from the durable headers,
    // which the worker sets.
    Control,
}

pub(crate) async fn serve(listener: TcpListener, catalog: Arc<Catalog>, port: Port) -> Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let catalog = Arc::clone(&catalog);
        tokio::spawn(async move {
            let service = service_fn(move |request| {
                let catalog = Arc::clone(&catalog);
                async move { Ok::<_, Infallible>(handle(&catalog, port, request).await) }
            });
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}

fn plain(status: StatusCode, message: &str) -> Reply {
    let mut reply = Response::new(Full::new(Bytes::from(format!("{message}\n"))));
    *reply.status_mut() = status;
    reply.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    reply
}

async fn handle(catalog: &Catalog, port: Port, request: Request<Incoming>) -> Reply {
    // A caller of an object tells Capsid's answers from the object's own.
    let durable = matches!(port, Port::Control) && request.headers().contains_key(CLASS_HEADER);
    match respond(catalog, port, request).await {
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

async fn respond(
    catalog: &Catalog,
    port: Port,
    request: Request<Incoming>,
) -> Result<Reply, Failure> {
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    if matches!(port, Port::Control)
        && let Some((class, key)) = durable(&request)?
    {
        let request = incoming(request, host.as_deref().unwrap_or("durable")).await?;
        let answer = catalog.durable(class, &key, request).await?;
        return answered(&format!("durable {class}/{key}"), answer);
    }

    let Target { name, active } = target(catalog, port, host.as_deref(), &request)?;
    let active = active.ok_or_else(|| {
        failure(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("script {name} has no version loaded yet"),
        )
    })?;
    if let Some(reason) = catalog.refused() {
        Record::refused(&name, &active, &reason).print();
        return Err(failure(StatusCode::TOO_MANY_REQUESTS, reason));
    }

    let version = catalog.version(active.clone()).await.map_err(|error| {
        failure(
            StatusCode::BAD_GATEWAY,
            format!("script {name} could not be loaded: {}", error.report()),
        )
    })?;
    let event = Event::Fetch(incoming(request, host.as_deref().unwrap_or(&name)).await?);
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
            let class = class.parse().map_err(|_| {
                failure(
                    StatusCode::BAD_REQUEST,
                    format!("{CLASS_HEADER} holds a durable class ID"),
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

// The script a request reaches on `port`.
fn target(
    catalog: &Catalog,
    port: Port,
    host: Option<&str>,
    request: &Request<Incoming>,
) -> Result<Target, Failure> {
    match port {
        Port::Published => catalog.route(host, request.uri().path()).ok_or_else(|| {
            failure(
                StatusCode::NOT_FOUND,
                "no script route matches this request",
            )
        }),
        Port::Control => {
            let name = request
                .headers()
                .get(SCRIPT_HEADER)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| {
                    failure(
                        StatusCode::BAD_REQUEST,
                        format!(
                            "a request on the control port names its script in {SCRIPT_HEADER}"
                        ),
                    )
                })?;
            catalog
                .named(name)
                .ok_or_else(|| failure(StatusCode::NOT_FOUND, format!("script {name} not found")))
        }
    }
}

// The request a script or an object receives for `request`, addressed to
// `host`.
async fn incoming(request: Request<Incoming>, host: &str) -> Result<HttpRequest, Failure> {
    let (parts, body) = request.into_parts();
    let body = Limited::new(body, MAX_BODY_BYTES)
        .collect()
        .await
        .map_err(|_| {
            failure(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("the request body is larger than {MAX_BODY_BYTES} bytes"),
            )
        })?
        .to_bytes();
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
    Ok(HttpRequest {
        method: parts.method.as_str().to_owned(),
        url: format!("http://{host}{path}"),
        headers,
        body: body.to_vec(),
    })
}

// The reply to the client of `name` for how its invocation ended.
fn answered(name: &str, answer: Answer) -> Result<Reply, Failure> {
    answer.into_reply(name).map(forwarded)
}

fn forwarded(response: HttpResponse) -> Reply {
    let mut reply = Response::new(Full::new(Bytes::from(response.body)));
    *reply.status_mut() =
        StatusCode::from_u16(response.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    for (name, value) in response.headers {
        if HOP_BY_HOP.contains(&name.as_str()) || name == "content-length" {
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
