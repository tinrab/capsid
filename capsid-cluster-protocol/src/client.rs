use std::{io, net::SocketAddr, path::Path, sync::Arc, time::Duration};

use capsid_client::Attachment;
use capsid_error::{self as error, Error, Result};
use capsid_host::ServiceTask;
use capsid_identity::{ControlTransport, Credentials, Info};
use capsid_model::{
    NodeId,
    api::{CREDENTIAL_VERSION, CREDENTIAL_VERSION_HEADER},
    cluster::Endpoint,
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::Bytes,
    client::conn::http1::{self, Connection, SendRequest},
    header::{CONNECTION, CONTENT_TYPE, HOST, UPGRADE},
    http::{HeaderMap, Request, StatusCode},
    upgrade::Upgraded,
};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{TlsConnector, client::TlsStream};

use crate::{
    ATTACHMENT_PROTOCOL, CLUSTER_HOST, Claim, HttpError, LEADER_HEADER, REQUEST_TIMEOUT, Route,
    Traffic, connect,
};

type Exchange = (
    SendRequest<Full<Bytes>>,
    Connection<TokioIo<TlsStream<Attachment>>, Full<Bytes>>,
);

const ATTACHMENT_TIMEOUT: Duration = Duration::from_secs(3);

const MAX_ATTEMPTS: usize = 8;

// Opens the node's transport to a controller and its TLS session, which names
// the controller by the address it is known at.
pub async fn connect_tls(
    root: &Path,
    info: &Info,
    target: Endpoint,
    traffic: Traffic,
    credentials: Option<Credentials<'_>>,
) -> Result<TlsStream<Attachment>> {
    let config = Arc::new(capsid_identity::client(info, credentials)?);
    let stream = connect(root, info, target, traffic).await?;
    let name = ServerName::IpAddress(target.address().ip().into());
    Ok(TlsConnector::from(config).connect(name, stream).await?)
}

async fn handshake(
    root: &Path,
    info: &Info,
    target: Endpoint,
    route: Route,
    credentials: Option<Credentials<'_>>,
) -> Result<Exchange> {
    let stream = connect_tls(root, info, target, route.traffic(), credentials).await?;
    Ok(http1::handshake(TokioIo::new(stream))
        .await
        .map_err(HttpError::from)?)
}

pub async fn attachment_connect(
    root: &Path,
    info: &Info,
    credentials: Credentials<'_>,
    claim: &Claim,
) -> Result<TokioIo<Upgraded>> {
    any_controller(info, |target| {
        attachment_once(root, info, target, credentials, claim)
    })
    .await
}

// Tries each known controller in order and returns the first success.
pub async fn any_controller<T, F>(info: &Info, mut attempt: impl FnMut(Endpoint) -> F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    let mut last = None;
    for target in &info.controllers {
        match attempt(*target).await {
            Ok(value) => return Ok(value),
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap_or_else(|| Error::busy("no controller is known")))
}

async fn attachment_once(
    root: &Path,
    info: &Info,
    target: Endpoint,
    credentials: Credentials<'_>,
    claim: &Claim,
) -> Result<TokioIo<Upgraded>> {
    let body = serde_json::to_vec(claim)?;
    capsid_host::with_deadline(ATTACHMENT_TIMEOUT, "worker attachment handshake", async {
        let route = Route::Attachment;
        let (mut sender, connection) =
            handshake(root, info, target, route, Some(credentials)).await?;
        let connection =
            ServiceTask::<Error>::spawn("worker attachment connection", |_| async move {
                let _ = connection.with_upgrades().await;
                Ok(())
            });
        let request = Request::builder()
            .method(route.method())
            .uri(route.path())
            .header(HOST, CLUSTER_HOST)
            .header(CONNECTION, "upgrade")
            .header(UPGRADE, ATTACHMENT_PROTOCOL)
            .body(Full::new(Bytes::from(body)))
            .map_err(HttpError::from)?;
        let mut response = sender
            .send_request(request)
            .await
            .map_err(HttpError::from)?;
        if response.status() != StatusCode::SWITCHING_PROTOCOLS
            || response
                .headers()
                .get(UPGRADE)
                .is_none_or(|value| value != ATTACHMENT_PROTOCOL)
        {
            return Err(Error::denied("worker attachment was rejected"));
        }

        let upgraded = hyper::upgrade::on(&mut response)
            .await
            .map_err(HttpError::from)?;
        drop(connection);
        Ok(TokioIo::new(upgraded))
    })
    .await?
}

pub async fn request<T: DeserializeOwned>(
    root: &Path,
    info: &Info,
    credentials: Option<Credentials<'_>>,
    route: Route,
    body: &impl Serialize,
) -> Result<T> {
    let bytes = request_bytes(root, info, credentials, route, body).await?;
    serde_json::from_slice(&bytes)
        .map_err(|error| Error::internal("invalid cluster response").with_source(error))
}

pub async fn request_bytes(
    root: &Path,
    info: &Info,
    credentials: Option<Credentials<'_>>,
    route: Route,
    body: &impl Serialize,
) -> Result<Vec<u8>> {
    let body = serde_json::to_vec(body)?;
    if body.len() > route.request_limit() {
        return Err(Error::invalid("cluster request exceeds its size limit"));
    }

    // Tried from the end: the first controller first. libp2p control reaches
    // the single controller by its peer identity.
    let mut pending: Vec<Endpoint> = if info.control_transport == ControlTransport::Tcp {
        info.controllers.iter().rev().copied().collect()
    } else {
        vec![info.primary()?]
    };
    let mut tried = Vec::new();
    let mut last = None;
    while let Some(endpoint) = pending.pop() {
        if tried.contains(&endpoint) {
            continue;
        }

        tried.push(endpoint);
        match request_once(root, info, endpoint, credentials, route, &body).await {
            Err(error) if not_executed(&error) && tried.len() < MAX_ATTEMPTS => {
                if let Some(leader) = leader_hint(&error)
                    && info.control_transport == ControlTransport::Tcp
                {
                    pending.push(leader);
                }

                last = Some(error);
            }
            result => return result,
        }
    }
    Err(last.unwrap_or_else(|| Error::busy("no controller is reachable")))
}

fn not_executed(error: &Error) -> bool {
    error::leader(error).is_some()
        || error::find::<io::Error>(error)
            .is_some_and(|error| error.kind() == io::ErrorKind::ConnectionRefused)
}

fn leader_hint(error: &Error) -> Option<Endpoint> {
    let address: SocketAddr = error::leader(error)??.parse().ok()?;
    Endpoint::try_from(address).ok()
}

async fn request_once(
    root: &Path,
    info: &Info,
    target: Endpoint,
    credentials: Option<Credentials<'_>>,
    route: Route,
    body: &[u8],
) -> Result<Vec<u8>> {
    let body = Bytes::copy_from_slice(body);
    let exchange = async {
        let (mut sender, connection) = handshake(root, info, target, route, credentials).await?;
        let operation = async {
            let request = Request::builder()
                .method(route.method())
                .uri(route.path())
                .header(HOST, CLUSTER_HOST)
                .header(CONNECTION, "close")
                .header(CONTENT_TYPE, "application/json")
                .body(Full::new(body))
                .map_err(HttpError::from)?;
            let response = sender
                .send_request(request)
                .await
                .map_err(HttpError::from)?;
            drop(sender);
            let status = response.status();
            let leader = header(response.headers(), LEADER_HEADER).map(str::to_owned);
            if route == Route::EgressCredential
                && status == StatusCode::OK
                && (header(response.headers(), CONTENT_TYPE.as_str())
                    != Some("application/octet-stream")
                    || header(response.headers(), CREDENTIAL_VERSION_HEADER)
                        != Some(CREDENTIAL_VERSION))
            {
                return Err(Error::internal("invalid enrolled credential response"));
            }

            let bytes = Limited::new(response.into_body(), route.response_limit())
                .collect()
                .await
                .map_err(HttpError::Body)?
                .to_bytes();
            if status == StatusCode::MISDIRECTED_REQUEST {
                return Err(Error::not_leader(leader));
            }

            if status != StatusCode::OK {
                return Err(Error::response(status, &bytes));
            }
            Ok(bytes.to_vec())
        };
        let (_, result) = tokio::join!(connection, operation);
        result
    };
    capsid_host::with_deadline(
        REQUEST_TIMEOUT,
        "cluster request; retry with the retained enrollment or renewal state",
        exchange,
    )
    .await?
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

// Opens TLS to a worker's node identity and requires the worker to select `alpn`.
pub async fn connect_worker<S>(
    info: &Info,
    credentials: Credentials<'_>,
    node: NodeId,
    alpn: &[u8],
    stream: S,
) -> Result<TlsStream<S>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut config = capsid_identity::client(info, Some(credentials))?;
    config.alpn_protocols = vec![alpn.to_vec()];
    let name = ServerName::try_from(capsid_identity::worker_name(node))
        .map_err(capsid_identity::Error::from)?;
    let stream = TlsConnector::from(Arc::new(config))
        .connect(name, stream)
        .await?;
    if stream.get_ref().1.alpn_protocol() != Some(alpn) {
        return Err(Error::denied("worker selected another protocol"));
    }
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use hyper::http::HeaderValue;

    use super::*;

    #[test]
    fn test_a_redirect_names_its_leader_only_when_the_address_is_usable() {
        let redirect = Error::not_leader(Some("10.0.0.10:7000".into()));
        assert!(not_executed(&redirect));
        assert_eq!(
            leader_hint(&redirect).map(SocketAddr::from),
            Some(SocketAddr::from(([10, 0, 0, 10], 7000)))
        );
        assert!(leader_hint(&Error::not_leader(None)).is_none());
        assert!(leader_hint(&Error::not_leader(Some("not an address".into()))).is_none());
    }

    #[test]
    fn test_only_refused_connections_and_redirects_are_safe_to_retry() {
        let refused = Error::from(io::Error::from(io::ErrorKind::ConnectionRefused));
        assert!(not_executed(&refused));
        let reset = Error::from(io::Error::from(io::ErrorKind::ConnectionReset));
        assert!(!not_executed(&reset));
        assert!(!not_executed(&Error::busy("controller is busy")));
    }

    #[test]
    fn test_a_header_must_be_visible_text() {
        let mut headers = HeaderMap::new();
        headers.insert("x-capsid", HeaderValue::from_static("leader"));
        assert_eq!(header(&headers, "x-capsid"), Some("leader"));
        assert_eq!(header(&headers, "x-other"), None);
    }
}
