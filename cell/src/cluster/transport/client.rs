//! Bounded authenticated client requests and attachment handshakes.

use super::{
    BODY_LIMIT, Endpoint, Info, REQUEST_TIMEOUT, Task, artifacts, bulk_path, connect, connect_bulk,
    controllers, pki,
};
use crate::{
    cluster::{
        attachments::{Claim, PROTOCOL},
        dispatch::EXECUTION_BODY_LIMIT,
    },
    error::BoundaryError,
    store::NOT_LEADER,
};
use axum::{
    body::Bytes,
    http::{Method, Request, StatusCode},
};
use http_body_util::{BodyExt, Full, Limited};
use hyper_util::rt::TokioIo;
use serde::{Serialize, de::DeserializeOwned};
use std::{io, net::SocketAddr, sync::Arc, time::Duration};
use tokio_rustls::TlsConnector;

/// Open a worker attachment through the first controller that accepts it.
pub(in crate::cluster) async fn attachment_connect(
    info: &Info,
    credentials: (&str, &str),
    claim: &Claim,
) -> io::Result<TokioIo<hyper::upgrade::Upgraded>> {
    let mut last = None;
    for target in &info.controllers {
        match attachment_once(info, *target, credentials, claim).await {
            Ok(upgraded) => return Ok(upgraded),
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap_or_else(|| io::Error::other("no controller is known")))
}

async fn attachment_once(
    info: &Info,
    target: Endpoint,
    credentials: (&str, &str),
    claim: &Claim,
) -> io::Result<TokioIo<hyper::upgrade::Upgraded>> {
    let config = Arc::new(pki::client(info, Some(credentials))?);
    tokio::time::timeout(Duration::from_secs(3), async {
        let stream = connect_bulk(info, target).await?;
        let name = rustls::pki_types::ServerName::IpAddress(target.0.ip().into());
        let stream = TlsConnector::from(config).connect(name, stream).await?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(io::Error::other)?;
        let task = Task(tokio::spawn(async move {
            let _ = connection.with_upgrades().await;
        }));
        let request = Request::builder()
            .method(Method::POST)
            .uri("/worker/v1/attachment")
            .header("host", "cell-cluster")
            .header("connection", "upgrade")
            .header("upgrade", PROTOCOL)
            .body(Full::new(Bytes::from(
                serde_json::to_vec(claim).map_err(io::Error::other)?,
            )))
            .map_err(io::Error::other)?;
        let mut response = sender
            .send_request(request)
            .await
            .map_err(io::Error::other)?;
        if response.status() != StatusCode::SWITCHING_PROTOCOLS
            || response
                .headers()
                .get("upgrade")
                .is_none_or(|v| v != PROTOCOL)
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "worker attachment was rejected",
            ));
        }
        let upgraded = hyper::upgrade::on(&mut response)
            .await
            .map_err(io::Error::other)?;
        drop(task);
        Ok(TokioIo::new(upgraded))
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "worker attachment handshake timed out",
        )
    })?
}

pub(in crate::cluster) async fn request<T: DeserializeOwned>(
    info: &Info,
    credentials: Option<(&str, &str)>,
    method: Method,
    path: &str,
    body: &impl Serialize,
) -> io::Result<T> {
    let bytes = request_bytes(info, credentials, method, path, body).await?;
    serde_json::from_slice(&bytes).map_err(|_| io::Error::other("invalid cluster response"))
}

/// Send to the known controllers in order, going first to a leader one of
/// them names. A request is retried elsewhere only when it certainly did not
/// run: the connection was refused or the controller said it follows.
pub(in crate::cluster) async fn request_bytes(
    info: &Info,
    credentials: Option<(&str, &str)>,
    method: Method,
    path: &str,
    body: &impl Serialize,
) -> io::Result<Vec<u8>> {
    // Tried from the end: the first controller first. libp2p control reaches
    // the single controller by its peer identity.
    let mut pending: Vec<Endpoint> =
        if info.control_transport == super::super::ControlTransport::Tcp {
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
        match request_once(info, endpoint, credentials, method.clone(), path, body).await {
            Err(error) if not_executed(&error) && tried.len() < 8 => {
                if let Some(leader) = leader_hint(&error)
                    && info.control_transport == super::super::ControlTransport::Tcp
                {
                    pending.push(leader);
                }
                last = Some(error);
            }
            result => return result,
        }
    }
    Err(last.unwrap_or_else(|| io::Error::other("no controller is reachable")))
}

fn not_executed(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::ConnectionRefused || error.to_string().contains(NOT_LEADER)
}

fn leader_hint(error: &io::Error) -> Option<Endpoint> {
    let text = error.to_string();
    let (_, address) = text.split_once(LEADER_HINT)?;
    let address: SocketAddr = address.split_whitespace().next()?.parse().ok()?;
    Endpoint::try_from(address).ok()
}

/// Prefix of the leader address in a follower's refusal.
pub(in crate::cluster) const LEADER_HINT: &str = "; leader ";

async fn request_once(
    info: &Info,
    target: Endpoint,
    credentials: Option<(&str, &str)>,
    method: Method,
    path: &str,
    body: &impl Serialize,
) -> io::Result<Vec<u8>> {
    let egress =
        path == super::super::egress::PATH || path == super::super::egress::CREDENTIAL_PATH;
    let limit = if egress {
        super::super::egress::BODY_LIMIT
    } else if path == controllers::RAFT_PATH || path == artifacts::PATH {
        controllers::BODY_LIMIT
    } else if path == "/worker/v1/execution"
        || path == "/worker/v1/secret-environment"
        || path == "/proxy/v1/routes"
        || path == "/proxy/v1/close"
        || path == "/proxy/v1/relay"
        || path == "/worker/v1/artifact"
        || path == "/worker/v1/attachments"
    {
        EXECUTION_BODY_LIMIT
    } else {
        BODY_LIMIT
    };
    let body = serde_json::to_vec(body).map_err(io::Error::other)?;
    if body.len() > limit {
        return Err(io::Error::other("cluster request exceeds its size limit"));
    }
    let config = Arc::new(pki::client(info, credentials)?);
    tokio::time::timeout(REQUEST_TIMEOUT, async {
        let stream = if bulk_path(path) {
            connect_bulk(info, target).await?
        } else {
            connect(info, target).await?
        };
        let name = rustls::pki_types::ServerName::IpAddress(target.0.ip().into());
        let stream = TlsConnector::from(config).connect(name, stream).await?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(io::Error::other)?;
        let operation = async {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header("host", "cell-cluster")
                .header("connection", "close")
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(body)))
                .map_err(io::Error::other)?;
            let response = sender
                .send_request(request)
                .await
                .map_err(io::Error::other)?;
            drop(sender);
            let status = response.status();
            if path == super::super::egress::CREDENTIAL_PATH
                && status == StatusCode::OK
                && (response
                    .headers()
                    .get("content-type")
                    .and_then(|value| value.to_str().ok())
                    != Some("application/octet-stream")
                    || response
                        .headers()
                        .get("x-cell-credential-version")
                        .and_then(|value| value.to_str().ok())
                        != Some("1"))
            {
                return Err(io::Error::other("invalid enrolled credential response"));
            }
            let response_limit = if egress {
                if path == super::super::egress::CREDENTIAL_PATH {
                    4096
                } else {
                    super::super::egress::RESPONSE_LIMIT
                }
            } else {
                limit
            };
            let bytes = Limited::new(response.into_body(), response_limit)
                .collect()
                .await
                .map_err(io::Error::other)?
                .to_bytes();
            if status != StatusCode::OK {
                return Err(BoundaryError::response(status.as_u16(), &bytes));
            }
            Ok(bytes.to_vec())
        };
        let (_, result) = tokio::join!(connection, operation);
        result
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "cluster request timed out; retry with the retained enrollment or renewal state",
        )
    })?
}
