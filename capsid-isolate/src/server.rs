use std::{convert::Infallible, sync::Arc, time::Duration};

use capsid_model::script::SCRIPT_HEADER;
use capsid_protocol::ErrorReport;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header::{self, HeaderName, HeaderValue},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::{net::TcpListener, sync::oneshot};

use crate::{
    catalog::{Catalog, Target},
    error::Result,
    executor::Job,
    invocation::{Answer, Event, HttpRequest, HttpResponse, Record},
};

// The largest request body a script receives.
const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;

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

// Why a request got no response from a script, as its client reads it.
type Failure = (StatusCode, String);

#[derive(Debug, Clone, Copy)]
pub(crate) enum Port {
    // Routes a request by its host and path.
    Published,

    // Takes the script's name from the script header; `capsid script fetch`
    // reaches it.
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

fn failure(status: StatusCode, message: impl Into<String>) -> Failure {
    (status, message.into())
}

async fn handle(catalog: &Catalog, port: Port, request: Request<Incoming>) -> Reply {
    match respond(catalog, port, request).await {
        Ok(reply) => reply,
        Err((status, message)) => plain(status, &message),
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
    let event = event(request, host.as_deref().unwrap_or(&name)).await?;

    let (reply, answer) = oneshot::channel();
    let wall = Duration::from_millis(version.limits.wall_ms);
    catalog
        .pool
        .submit(
            &active,
            Job::Invoke {
                version,
                event,
                reply,
            },
        )
        .map_err(|error| failure(StatusCode::SERVICE_UNAVAILABLE, error.to_string()))?;
    let answer = match tokio::time::timeout(wall, answer).await {
        Ok(Ok(answer)) => answer,
        Ok(Err(_)) => {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "the script host dropped the request",
            ));
        }
        Err(_) => Answer::TimedOut,
    };
    answered(&name, answer)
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

// The fetch event a script receives for `request`, addressed to `host`.
async fn event(request: Request<Incoming>, host: &str) -> Result<Event, Failure> {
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
            header.as_str() != SCRIPT_HEADER && !HOP_BY_HOP.contains(&header.as_str())
        })
        .map(|(header, value)| {
            (
                header.as_str().to_owned(),
                String::from_utf8_lossy(value.as_bytes()).into_owned(),
            )
        })
        .collect();
    let path = parts.uri.path_and_query().map_or("/", |path| path.as_str());
    Ok(Event::Fetch(HttpRequest {
        method: parts.method.as_str().to_owned(),
        url: format!("http://{host}{path}"),
        headers,
        body: body.to_vec(),
    }))
}

// The reply to the client of script `name` for how its invocation ended.
fn answered(name: &str, answer: Answer) -> Result<Reply, Failure> {
    match answer {
        Answer::Response(response) => Ok(forwarded(response)),
        Answer::TimedOut => Err(failure(
            StatusCode::GATEWAY_TIMEOUT,
            "the script did not respond in time",
        )),
        Answer::Completed => Err(failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "the script finished without a response",
        )),
        // The exception is in the script's logs; a client sees only that it
        // failed, as from any server.
        Answer::Failed => Err(failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "the script failed; see capsid script logs",
        )),
        Answer::Unloadable(error) => Err(failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("script {name} could not be loaded: {}", error.report()),
        )),
        Answer::Exceeded(breach) => {
            Err(failure(StatusCode::SERVICE_UNAVAILABLE, breach.describe()))
        }
    }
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
