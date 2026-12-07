use std::{convert::Infallible, sync::Arc, time::Duration};

use capsid_model::script::SCRIPT_HEADER;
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
    invocation::{Answer, Event, HttpRequest},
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

// Serves requests on `listener`: the published port routes them by host and
// path, and the control port by the script header.
pub(crate) async fn serve(
    listener: TcpListener,
    catalog: Arc<Catalog>,
    control: bool,
) -> Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let catalog = Arc::clone(&catalog);
        tokio::spawn(async move {
            let service = service_fn(move |request| {
                let catalog = Arc::clone(&catalog);
                async move { Ok::<_, Infallible>(handle(&catalog, control, request).await) }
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

async fn handle(catalog: &Catalog, control: bool, request: Request<Incoming>) -> Reply {
    match respond(catalog, control, request).await {
        Ok(reply) => reply,
        Err((status, message)) => plain(status, &message),
    }
}

async fn respond(
    catalog: &Catalog,
    control: bool,
    request: Request<Incoming>,
) -> Result<Reply, (StatusCode, String)> {
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let target = if control {
        let name = request
            .headers()
            .get(SCRIPT_HEADER)
            .and_then(|value| value.to_str().ok())
            .ok_or((
                StatusCode::BAD_REQUEST,
                format!("a request on the control port names its script in {SCRIPT_HEADER}"),
            ))?;
        catalog
            .named(name)
            .ok_or((StatusCode::NOT_FOUND, format!("script {name} not found")))?
    } else {
        catalog
            .route(host.as_deref(), request.uri().path())
            .ok_or((
                StatusCode::NOT_FOUND,
                "no script route matches this request".to_owned(),
            ))?
    };
    let Target { name, active } = target;
    let active = active.ok_or((
        StatusCode::SERVICE_UNAVAILABLE,
        format!("script {name} has no version loaded yet"),
    ))?;
    let version = catalog.version(active.clone()).await.map_err(|error| {
        (
            StatusCode::BAD_GATEWAY,
            format!("script {name} could not be loaded: {error}"),
        )
    })?;

    let (parts, body) = request.into_parts();
    let body = Limited::new(body, MAX_BODY_BYTES)
        .collect()
        .await
        .map_err(|_| {
            (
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
    let event = Event::Fetch(HttpRequest {
        method: parts.method.as_str().to_owned(),
        url: format!("http://{}{path}", host.as_deref().unwrap_or(&name)),
        headers,
        body: body.to_vec(),
    });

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
        .map_err(|error| (StatusCode::SERVICE_UNAVAILABLE, error.to_string()))?;
    let answer = tokio::time::timeout(wall, answer).await;
    let failed = |status, message: &str| Err((status, message.to_owned()));
    match answer {
        Err(_) | Ok(Ok(Answer::TimedOut)) => failed(
            StatusCode::GATEWAY_TIMEOUT,
            "the script did not respond in time",
        ),
        Ok(Err(_)) => failed(
            StatusCode::SERVICE_UNAVAILABLE,
            "the script host dropped the request",
        ),
        Ok(Ok(Answer::Completed)) => failed(
            StatusCode::INTERNAL_SERVER_ERROR,
            "the script finished without a response",
        ),
        // The exception is in the script's logs; a client sees only that it
        // failed, as from any server.
        Ok(Ok(Answer::Failed)) => failed(
            StatusCode::INTERNAL_SERVER_ERROR,
            "the script failed; see capsid script logs",
        ),
        Ok(Ok(Answer::Unloadable(error))) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("script {name} could not be loaded: {error}"),
        )),
        Ok(Ok(Answer::Exceeded(breach))) => {
            failed(StatusCode::SERVICE_UNAVAILABLE, breach.describe())
        }
        Ok(Ok(Answer::Response(response))) => {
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
            Ok(reply)
        }
    }
}
