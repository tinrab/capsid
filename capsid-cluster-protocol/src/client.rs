use std::{io, net::SocketAddr, sync::Arc, time::Duration};

use capsid_client::Attachment;
use capsid_core::units::bytes_usize;
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    net::{self, Upgrade, body},
};
use capsid_identity::{Credentials, Info};
use capsid_model::{NodeId, cluster::Endpoint};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    header::{CONTENT_TYPE, HOST},
    http::{HeaderMap, Request, Response, StatusCode},
    upgrade::Upgraded,
};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{TlsConnector, client::TlsStream};

use crate::{
    CLUSTER_HOST, Controller, HttpError, LEADER_HEADER, Link, REQUEST_TIMEOUT, Route, Traffic,
    WorkerProtocol, connect,
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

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
        if response.status() != StatusCode::OK {
            return Ok(Err(refusal(route, response).await?));
        }
        Ok(Ok(read(route, response).await?.to_vec()))
    };
    capsid_host::with_deadline(
        REQUEST_TIMEOUT,
        "cluster request; retry with the retained enrollment or renewal state",
        exchange,
    )
    .await?
}

// Takes one connection to a controller over for `protocol`, with the same two
// results as `exchange`.
pub(crate) async fn upgrade(
    root: &StateRoot,
    info: &Info,
    target: Controller,
    credentials: Credentials<'_>,
    route: Route,
    protocol: &str,
    body: Bytes,
) -> Result<Result<TokioIo<Upgraded>>> {
    let upgrade = async {
        let stream =
            connect_tls(root, info, target, route.traffic(), Some(credentials), &[]).await?;
        let mut sender = net::handshake(stream).await?;
        let request = net::upgrade_request(
            Request::builder()
                .method(route.method())
                .uri(route.path())
                .header(HOST, CLUSTER_HOST),
            protocol,
        )
        .body(body::full(body))
        .map_err(HttpError::from)?;
        Ok(match net::upgrade(&mut sender, request, protocol).await? {
            Upgrade::Switched(upgraded) => Ok(upgraded),
            Upgrade::Refused(response) => Err(refusal(route, response).await?),
        })
    };
    capsid_host::with_deadline(REQUEST_TIMEOUT, "controller upgrade", upgrade).await?
}

// The error of a controller that didn't do what `route` asks.
async fn refusal(route: Route, response: Response<Incoming>) -> Result<Error> {
    let status = response.status();
    if status == StatusCode::MISDIRECTED_REQUEST {
        let leader = header(response.headers(), LEADER_HEADER).map(str::to_owned);
        return Ok(Error::not_leader(leader));
    }
    Ok(Error::response(status, &read(route, response).await?))
}

async fn read(route: Route, response: Response<Incoming>) -> Result<Bytes> {
    let limit = bytes_usize(route.max_reply_bytes());
    Ok(Limited::new(response.into_body(), limit)
        .collect()
        .await
        .map_err(HttpError::Body)?
        .to_bytes())
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

// Opens TLS to a worker's node identity and requires the worker to select
// `protocol`.
pub async fn connect_worker<S>(
    info: &Info,
    credentials: Option<Credentials<'_>>,
    node: NodeId,
    protocol: WorkerProtocol,
    stream: S,
) -> Result<TlsStream<S>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut config = capsid_identity::client(info, credentials)?;
    config.alpn_protocols = vec![protocol.alpn().to_vec()];
    let name = ServerName::try_from(capsid_identity::worker_name(node))
        .map_err(capsid_identity::Error::from)?;
    let stream = capsid_host::with_deadline(
        HANDSHAKE_TIMEOUT,
        "worker TLS handshake",
        TlsConnector::from(Arc::new(config)).connect(name, stream),
    )
    .await??;
    if stream.get_ref().1.alpn_protocol() != Some(protocol.alpn()) {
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
