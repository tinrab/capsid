use std::{convert::Infallible, sync::Arc, time::Duration};

use capsid_core::units::{KIB, bytes_usize};
use capsid_model::private_network::{
    CALLER_HEADER, HttpRequest, HttpRule, Identity, normalize_path,
};
use hyper::{
    Method, Request, Response, StatusCode, Uri, Version,
    body::Incoming,
    client::conn::http1::SendRequest,
    header::{self, HeaderValue},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{
    io::{self, AsyncRead, AsyncWrite},
    sync::Mutex,
};

use crate::{
    error::{Error, Result},
    net::{
        RELAY_BUFFER_BYTES,
        body::{self, Body},
        handshake,
        hop::{self, Switch},
        relay_framed,
    },
};

const HEADER_TIMEOUT: Duration = Duration::from_secs(10);

const MAX_BUFFER_BYTES: usize = bytes_usize(64 * KIB);

// The rules a provided port enforces, and the caller of the connection.
pub struct Policy {
    pub rules: Vec<HttpRule>,

    pub caller: Identity,
}

// Serves HTTP/1.1 from `client` and forwards each request a rule admits to
// `backend` over one connection, with its path normalized and the caller in
// `capsid-caller`. Any other request gets 400 or 403 here and never reaches
// the backend.
async fn serve_rules<C, B>(client: C, backend: B, policy: Policy) -> Result<()>
where
    C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    B: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let sender = Arc::new(Mutex::new(handshake(backend).await?));
    let policy = Arc::new(policy);
    let service = service_fn(move |request| {
        let sender = Arc::clone(&sender);
        let policy = Arc::clone(&policy);
        async move { Ok::<_, Infallible>(forward(&sender, &policy, request).await) }
    });
    http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT)
        .max_buf_size(MAX_BUFFER_BYTES)
        .serve_connection(TokioIo::new(client), service)
        .with_upgrades()
        .await
        .map_err(|error| Error::denied("private HTTP connection failed").with_source(error))
}

// `serve_rules` toward a guest whose stream carries forwarding frames.
async fn serve_rules_to_guest<C, G>(client: C, mut guest: G, policy: Policy) -> Result<()>
where
    C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    G: AsyncRead + AsyncWrite + Unpin,
{
    let (backend, mut raw) = io::duplex(RELAY_BUFFER_BYTES);
    tokio::try_join!(
        serve_rules(client, backend, policy),
        relay_framed(&mut raw, &mut guest)
    )?;
    Ok(())
}

// `serve_rules` between a caller and a guest whose streams both carry
// forwarding frames, as a backend's worker relays them.
pub async fn serve_rules_framed<C, G>(mut caller: C, guest: G, policy: Policy) -> Result<()>
where
    C: AsyncRead + AsyncWrite + Unpin,
    G: AsyncRead + AsyncWrite + Unpin,
{
    let (client, mut raw) = io::duplex(RELAY_BUFFER_BYTES);
    tokio::try_join!(
        serve_rules_to_guest(client, guest, policy),
        relay_framed(&mut raw, &mut caller)
    )?;
    Ok(())
}

fn refuse(status: StatusCode, message: &'static str) -> Response<Body> {
    let mut response = Response::new(body::full(message));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

fn bad_request() -> Response<Body> {
    refuse(StatusCode::BAD_REQUEST, "invalid request\n")
}

// Whether a rule admits `request`, by its normalized `path`.
fn admitted(policy: &Policy, request: &Request<Incoming>, path: &str) -> bool {
    let headers = request.headers();
    let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let checked = HttpRequest {
        method: request.method().as_str(),
        path,
        header: &header,
        upgrade: headers.contains_key(header::UPGRADE),
    };
    policy
        .rules
        .iter()
        .any(|rule| rule.admits(&checked, &policy.caller))
}

async fn forward(
    sender: &Mutex<SendRequest<Body>>,
    policy: &Policy,
    mut request: Request<Incoming>,
) -> Response<Body> {
    // Only origin-form HTTP/1.x reaches the rules; absolute-form and CONNECT
    // name a destination the rules never saw.
    if request.method() == Method::CONNECT
        || request.uri().scheme().is_some()
        || request.uri().authority().is_some()
        || !matches!(request.version(), Version::HTTP_10 | Version::HTTP_11)
    {
        return bad_request();
    }

    let Ok(path) = normalize_path(request.uri().path()) else {
        return bad_request();
    };
    if !admitted(policy, &request, &path) {
        return refuse(
            StatusCode::FORBIDDEN,
            "refused by the service's HTTP rules\n",
        );
    }

    let target = match request.uri().query() {
        Some(query) => format!("{path}?{query}"),
        None => path,
    };
    let Ok(target) = target.parse::<Uri>() else {
        return bad_request();
    };
    *request.uri_mut() = target;
    let switch = Switch::take(&mut request);
    if hop::strip(request.headers_mut()).is_err() {
        return bad_request();
    }

    let Ok(caller) = HeaderValue::from_str(&policy.caller.to_string()) else {
        return bad_request();
    };
    hop::strip_reserved(request.headers_mut(), &[]);
    request.headers_mut().insert(CALLER_HEADER, caller);
    let mut sender = sender.lock().await;
    let sent = hop::forward_upgrade(request.map(body::passed), switch, &mut sender).await;
    let Ok((response, switched)) = sent else {
        return refuse(StatusCode::BAD_GATEWAY, "private backend failed\n");
    };
    if let Some(switched) = switched {
        // Either side may close it at any time.
        tokio::spawn(switched.relay());
    }
    response.map(body::passed)
}

#[cfg(test)]
mod tests;
