use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use axum::{
    body::Bytes,
    http::{Request, StatusCode},
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1::{self, SendRequest};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use serde::Serialize;
use tokio_rustls::TlsConnector;

use super::{BODY_LIMIT, credentials, peer_info};
use crate::{
    cluster::{
        Identity, pki,
        transport::{self, HttpError, Route, Traffic},
    },
    error::{Error, Result},
    host,
};

type Sender = SendRequest<Full<Bytes>>;

static IDLE: Mutex<BTreeMap<(PathBuf, SocketAddr), Sender>> = Mutex::new(BTreeMap::new());

pub(crate) async fn request(
    root: &Path,
    identity: &Identity,
    address: SocketAddr,
    route: Route,
    body: &impl Serialize,
) -> Result<Vec<u8>> {
    let body = Bytes::from(serde_json::to_vec(body)?);
    if body.len() > BODY_LIMIT {
        return Err(Error::invalid("controller request exceeds its size limit"));
    }

    let key = (root.to_owned(), address);
    let idle = host::lock(&IDLE).remove(&key);
    if let Some(sender) = idle
        && let Ok(result) = exchange(sender, route, body.clone()).await
    {
        return finish(key, result);
    }

    let sender = host::with_deadline(
        transport::REQUEST_TIMEOUT,
        "controller connection",
        open(root, identity, address),
    )
    .await??;
    let result = exchange(sender, route, body).await?;
    finish(key, result)
}

fn finish(
    key: (PathBuf, SocketAddr),
    (sender, status, bytes): (Sender, StatusCode, Bytes),
) -> Result<Vec<u8>> {
    host::lock(&IDLE).insert(key, sender);
    if status != StatusCode::OK {
        return Err(Error::response(status.as_u16(), &bytes));
    }
    Ok(bytes.to_vec())
}

async fn open(root: &Path, identity: &Identity, address: SocketAddr) -> Result<Sender> {
    let info = peer_info(identity, address)?;
    let issued = credentials(root, identity)?;
    let config = Arc::new(pki::client(&info, Some(issued.credentials()))?);
    let stream = transport::connect(&info, info.primary()?, Traffic::Control).await?;
    let name = ServerName::IpAddress(address.ip().into());
    let stream = TlsConnector::from(config).connect(name, stream).await?;
    let (sender, connection) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(HttpError::from)?;
    // Ends when either side closes the connection or drops its sender.
    tokio::spawn(connection);
    Ok(sender)
}

async fn exchange(
    mut sender: Sender,
    route: Route,
    body: Bytes,
) -> Result<(Sender, StatusCode, Bytes)> {
    host::with_deadline(transport::REQUEST_TIMEOUT, "controller request", async {
        sender.ready().await.map_err(HttpError::from)?;
        let request = Request::builder()
            .method(route.method())
            .uri(route.path())
            .header("host", "cell-cluster")
            .header("content-type", "application/json")
            .body(Full::new(body))
            .map_err(HttpError::from)?;
        let response = sender
            .send_request(request)
            .await
            .map_err(HttpError::from)?;
        let status = response.status();
        let bytes = Limited::new(response.into_body(), route.response_limit())
            .collect()
            .await
            .map_err(HttpError::Body)?
            .to_bytes();
        Ok::<_, Error>((sender, status, bytes))
    })
    .await?
}

#[cfg(test)]
pub(crate) fn idle(root: &Path) -> usize {
    host::lock(&IDLE)
        .keys()
        .filter(|(owner, _)| owner == root)
        .count()
}
