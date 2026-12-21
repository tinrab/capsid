use std::{io, net::SocketAddr, sync::Arc, time::Duration};

use capsid_client::Attachment;
use capsid_error::{Error, Result};
use capsid_host::{
    ServiceTask, StateRoot,
    net::{self, Upgrade},
};
use capsid_identity::{Credentials, Info};
use capsid_model::{
    NodeId,
    api::{CREDENTIAL_VERSION, CREDENTIAL_VERSION_HEADER},
    cluster::Endpoint,
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::Bytes,
    client::conn::http1::{self, Connection, SendRequest},
    header::{CONTENT_TYPE, HOST},
    http::{HeaderMap, Request, StatusCode},
    upgrade::Upgraded,
};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use serde::Serialize;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{TlsConnector, client::TlsStream};

use crate::{
    CLUSTER_HOST, Controller, HttpError, LEADER_HEADER, Link, REQUEST_TIMEOUT, Route, Traffic,
    connect,
};

type Exchange = (
    SendRequest<Full<Bytes>>,
    Connection<TokioIo<TlsStream<Attachment>>, Full<Bytes>>,
);

const UPGRADE_TIMEOUT: Duration = Duration::from_secs(3);

// Of the reason a controller gives for not switching.
const MAX_REFUSAL_BYTES: usize = 64 * 1024;

pub(crate) const MAX_ATTEMPTS: usize = 8;

// Opens the node's transport to a controller and its TLS session, which names
// the controller by the address it is known at.
pub async fn connect_tls(
    root: &StateRoot,
    info: &Info,
    target: Controller,
    traffic: Traffic,
    credentials: Option<Credentials<'_>>,
    protocols: &[&[u8]],
) -> Result<TlsStream<Attachment>> {
    let mut config = capsid_identity::client(info, credentials)?;
    config.alpn_protocols = protocols.iter().map(|name| name.to_vec()).collect();
    let stream = connect(root, info, target, traffic).await?;
    Ok(TlsConnector::from(Arc::new(config))
        .connect(target.server_name()?, stream)
        .await?)
}

async fn handshake(
    root: &StateRoot,
    info: &Info,
    target: Controller,
    route: Route,
    credentials: Option<Credentials<'_>>,
) -> Result<Exchange> {
    let stream = connect_tls(root, info, target, route.traffic(), credentials, &[]).await?;
    Ok(http1::handshake(TokioIo::new(stream))
        .await
        .map_err(HttpError::from)?)
}

// Takes a connection to the leading controller over for `protocol`, with the
// request `body` of `route`.
pub async fn upgrade_connect(
    root: &StateRoot,
    info: &Info,
    credentials: Credentials<'_>,
    route: Route,
    protocol: &'static str,
    body: &impl Serialize,
) -> Result<TokioIo<Upgraded>> {
    let body = Bytes::from(serde_json::to_vec(body)?);
    any_controller(root, info, |target| {
        upgrade_once(
            root,
            info,
            target,
            credentials,
            route,
            protocol,
            body.clone(),
        )
    })
    .await
}

// Tries each known controller in order and returns the first success.
pub async fn any_controller<T, F>(
    root: &StateRoot,
    info: &Info,
    mut attempt: impl FnMut(Controller) -> F,
) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    let mut last = None;
    for target in Controller::known(root, info)? {
        match attempt(target).await {
            Ok(value) => return Ok(value),
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap_or_else(|| Error::busy("no controller is known")))
}

async fn upgrade_once(
    root: &StateRoot,
    info: &Info,
    target: Controller,
    credentials: Credentials<'_>,
    route: Route,
    protocol: &'static str,
    body: Bytes,
) -> Result<TokioIo<Upgraded>> {
    capsid_host::with_deadline(UPGRADE_TIMEOUT, "controller upgrade handshake", async {
        let (mut sender, connection) =
            handshake(root, info, target, route, Some(credentials)).await?;
        let connection = ServiceTask::<Error>::spawn("controller upgrade", |_| async move {
            let _ = connection.with_upgrades().await;
            Ok(())
        });
        let request = net::upgrade_request(
            Request::builder()
                .method(route.method())
                .uri(route.path())
                .header(HOST, CLUSTER_HOST),
            protocol,
        )
        .body(Full::new(body))
        .map_err(HttpError::from)?;
        match net::upgrade(&mut sender, request, protocol).await? {
            Upgrade::Switched(upgraded) => {
                drop(connection);
                Ok(upgraded)
            }
            Upgrade::Refused(response) => {
                let status = response.status();
                let leader = header(response.headers(), LEADER_HEADER).map(str::to_owned);
                let bytes = Limited::new(response.into_body(), MAX_REFUSAL_BYTES)
                    .collect()
                    .await
                    .map_err(HttpError::Body)?
                    .to_bytes();
                if status == StatusCode::MISDIRECTED_REQUEST {
                    return Err(Error::not_leader(leader));
                }
                Err(Error::response(status, &bytes))
            }
        }
    })
    .await?
}

// One request on a connection of its own, for a command or a node that sends
// few; a running node keeps a `Link`.
pub async fn request_bytes(
    root: &StateRoot,
    info: &Info,
    credentials: Option<Credentials<'_>>,
    route: Route,
    body: &impl Serialize,
) -> Result<Vec<u8>> {
    Link::new(root.clone())
        .request_bytes(info, credentials, route, body)
        .await
}

pub(crate) fn not_executed(error: &Error) -> bool {
    error.leader().is_some()
        || error.io().is_some_and(|error| {
            // A stopped daemon leaves its socket behind or removes it.
            matches!(
                error.kind(),
                io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
            )
        })
}

pub(crate) fn leader_hint(error: &Error) -> Option<Endpoint> {
    let address: SocketAddr = error.leader()??.parse().ok()?;
    Endpoint::try_from(address).ok()
}

// Sends one request. The outer error is the transport's, and the inner result
// is what the controller answered.
pub(crate) async fn exchange(
    link: &Link,
    info: &Info,
    target: Controller,
    credentials: Option<Credentials<'_>>,
    route: Route,
    body: Bytes,
) -> Result<Result<Vec<u8>>> {
    let exchange = async {
        let request = Request::builder()
            .method(route.method())
            .uri(format!("https://{CLUSTER_HOST}{}", route.path()))
            .header(CONTENT_TYPE, "application/json")
            .body(Full::new(body))
            .map_err(HttpError::from)?;
        let response = link
            .send(info, target, route.traffic(), credentials, request)
            .await?;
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
            return Ok(Err(Error::not_leader(leader)));
        }

        if status != StatusCode::OK {
            return Ok(Err(Error::response(status, &bytes)));
        }
        Ok(Ok(bytes.to_vec()))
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
