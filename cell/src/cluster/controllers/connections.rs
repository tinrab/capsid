//! One reused TLS connection per peer controller for Raft and artifacts, so
//! heartbeats do not pay a TCP and TLS handshake each.

use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use axum::{
    body::Bytes,
    http::{Method, Request, StatusCode},
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1::{self, SendRequest};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use serde::Serialize;
use tokio_rustls::TlsConnector;

use super::{BODY_LIMIT, credentials, peer_info};
use crate::{
    cluster::{Identity, pki, transport},
    error::BoundaryError,
};

type Sender = SendRequest<Full<Bytes>>;

/// Idle connections by controller root and peer address.
static IDLE: Mutex<BTreeMap<(PathBuf, SocketAddr), Sender>> = Mutex::new(BTreeMap::new());

/// Send one request to the controller at `address` and return its body.
/// A request on a reused connection that fails is sent again on a new one,
/// so `path` must name a request that is safe to repeat.
pub(super) async fn request(
    root: &Path,
    identity: &Identity,
    address: SocketAddr,
    path: &'static str,
    body: &impl Serialize,
) -> io::Result<Vec<u8>> {
    let body = Bytes::from(serde_json::to_vec(body).map_err(io::Error::other)?);
    if body.len() > BODY_LIMIT {
        return Err(io::Error::other(
            "controller request exceeds its size limit",
        ));
    }
    let key = (root.to_owned(), address);
    let idle = IDLE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&key);
    if let Some(sender) = idle
        && let Ok(result) = exchange(sender, path, body.clone()).await
    {
        return finish(key, result);
    }
    let sender = tokio::time::timeout(transport::REQUEST_TIMEOUT, open(root, identity, address))
        .await
        .map_err(|_| {
            io::Error::new(io::ErrorKind::TimedOut, "controller connection timed out")
        })??;
    let result = exchange(sender, path, body).await?;
    finish(key, result)
}

/// Keep the connection for the next request, then report the response.
fn finish(
    key: (PathBuf, SocketAddr),
    (sender, status, bytes): (Sender, StatusCode, Bytes),
) -> io::Result<Vec<u8>> {
    IDLE.lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(key, sender);
    if status != StatusCode::OK {
        return Err(BoundaryError::response(status.as_u16(), &bytes));
    }
    Ok(bytes.to_vec())
}

async fn open(root: &Path, identity: &Identity, address: SocketAddr) -> io::Result<Sender> {
    let info = peer_info(identity, address)?;
    let (certificate, key) = credentials(root, identity)?;
    let config = Arc::new(pki::client(&info, Some((&certificate, &key)))?);
    let stream = transport::connect(&info, info.primary()?).await?;
    let name = ServerName::IpAddress(address.ip().into());
    let stream = TlsConnector::from(config).connect(name, stream).await?;
    let (sender, connection) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(io::Error::other)?;
    // Ends when either side closes the connection or drops its sender.
    tokio::spawn(connection);
    Ok(sender)
}

async fn exchange(
    mut sender: Sender,
    path: &'static str,
    body: Bytes,
) -> io::Result<(Sender, StatusCode, Bytes)> {
    tokio::time::timeout(transport::REQUEST_TIMEOUT, async {
        sender.ready().await.map_err(io::Error::other)?;
        let request = Request::builder()
            .method(Method::POST)
            .uri(path)
            .header("host", "cell-cluster")
            .header("content-type", "application/json")
            .body(Full::new(body))
            .map_err(io::Error::other)?;
        let response = sender
            .send_request(request)
            .await
            .map_err(io::Error::other)?;
        let status = response.status();
        let bytes = Limited::new(response.into_body(), BODY_LIMIT)
            .collect()
            .await
            .map_err(io::Error::other)?
            .to_bytes();
        Ok((sender, status, bytes))
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "controller request timed out"))?
}

/// Idle connections this controller keeps open.
#[cfg(test)]
pub(super) fn idle(root: &Path) -> usize {
    IDLE.lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .keys()
        .filter(|(owner, _)| owner == root)
        .count()
}
