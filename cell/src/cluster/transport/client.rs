//! Bounded authenticated client requests and attachment handshakes.

use super::*;

pub(in crate::cluster) async fn attachment_connect(
    info: &Info,
    credentials: (&str, &str),
    claim: &crate::cluster::attachments::Claim,
) -> io::Result<Option<TokioIo<hyper::upgrade::Upgraded>>> {
    let config = Arc::new(pki::client(info, Some(credentials))?);
    tokio::time::timeout(Duration::from_secs(3), async {
        let stream = connect_bulk(info).await?;
        let name = rustls::pki_types::ServerName::IpAddress(info.endpoint.0.ip().into());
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
            .header("upgrade", crate::cluster::attachments::PROTOCOL)
            .body(Full::new(Bytes::from(
                serde_json::to_vec(claim).map_err(io::Error::other)?,
            )))
            .map_err(io::Error::other)?;
        let mut response = sender
            .send_request(request)
            .await
            .map_err(io::Error::other)?;
        if claim.failure.is_some() && response.status() == StatusCode::OK {
            return Ok(None);
        }
        if response.status() != StatusCode::SWITCHING_PROTOCOLS
            || response
                .headers()
                .get("upgrade")
                .is_none_or(|v| v != crate::cluster::attachments::PROTOCOL)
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
        Ok(Some(TokioIo::new(upgraded)))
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

pub(in crate::cluster) async fn request_bytes(
    info: &Info,
    credentials: Option<(&str, &str)>,
    method: Method,
    path: &str,
    body: &impl Serialize,
) -> io::Result<Vec<u8>> {
    let limit = if path == "/worker/v1/execution"
        || path == "/worker/v1/secret-environment"
        || path == "/proxy/v1/routes"
        || path == "/proxy/v1/close"
        || path == "/proxy/v1/relay"
        || path == "/worker/v1/artifact"
        || path == "/worker/v1/attachments"
    {
        crate::cluster::dispatch::EXECUTION_BODY_LIMIT
    } else {
        BODY_LIMIT
    };
    let body = serde_json::to_vec(body).map_err(io::Error::other)?;
    if body.len() > limit {
        return Err(io::Error::other("cluster request exceeds its size limit"));
    }
    let config = Arc::new(pki::client(info, credentials)?);
    tokio::time::timeout(REQUEST_TIMEOUT, async {
        let stream = if path == "/worker/v1/artifact" {
            connect_bulk(info).await?
        } else {
            connect(info).await?
        };
        let name = rustls::pki_types::ServerName::IpAddress(info.endpoint.0.ip().into());
        let stream = TlsConnector::from(config).connect(name, stream).await?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(io::Error::other)?;
        let _task = Task(tokio::spawn(async move {
            let _ = connection.await;
        }));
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
        let status = response.status();
        let bytes = Limited::new(response.into_body(), limit)
            .collect()
            .await
            .map_err(io::Error::other)?
            .to_bytes();
        if status != StatusCode::OK {
            return Err(crate::error::BoundaryError::response(
                status.as_u16(),
                &bytes,
            ));
        }
        Ok(bytes.to_vec())
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "cluster request timed out; retry with the retained enrollment or renewal state",
        )
    })?
}
