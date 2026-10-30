//! Bounded raw credential delivery, separate from ordinary JSON responses.

use super::Client;
use crate::{
    egress::{gateway::AUTHORITY_TIMEOUT, grants::CredentialRequest},
    secrets::Value,
};
use axum::{
    body::Bytes,
    http::{Method, Request},
};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use std::io;
use zeroize::Zeroizing;

impl Client {
    pub(crate) async fn egress_credential(&self, value: &CredentialRequest) -> io::Result<Value> {
        tokio::time::timeout(AUTHORITY_TIMEOUT, async {
            let socket = self.connect().await?;
            let (mut sender, connection) = http1::Builder::new()
                .max_headers(16)
                .max_buf_size(16 * 1024)
                .handshake(TokioIo::new(socket))
                .await
                .map_err(|_| io::Error::other("credential authority connection failed"))?;
            let operation = async {
                let request = Request::builder()
                    .method(Method::POST)
                    .uri("/v1/egress/credential")
                    .header("host", "cell")
                    .header("connection", "close")
                    .header("content-type", "application/json")
                    .body(Full::new(Bytes::from(
                        serde_json::to_vec(value).map_err(io::Error::other)?,
                    )))
                    .map_err(io::Error::other)?;
                let response = sender
                    .send_request(request)
                    .await
                    .map_err(|_| io::Error::other("credential authority unavailable"))?;
                drop(sender);
                if response.status() != axum::http::StatusCode::OK {
                    return Err(io::Error::new(
                        match response.status().as_u16() {
                            400 => io::ErrorKind::InvalidInput,
                            403 => io::ErrorKind::PermissionDenied,
                            409 => io::ErrorKind::AlreadyExists,
                            429 => io::ErrorKind::WouldBlock,
                            _ => io::ErrorKind::NotConnected,
                        },
                        "broker credential delivery denied or unavailable",
                    ));
                }
                if response
                    .headers()
                    .get("content-type")
                    .and_then(|value| value.to_str().ok())
                    != Some("application/octet-stream")
                    || response
                        .headers()
                        .get("x-cell-credential-version")
                        .and_then(|value| value.to_str().ok())
                        != Some("1")
                    || response.headers().contains_key("content-encoding")
                {
                    return Err(io::Error::other("invalid credential authority response"));
                }
                let mut body = response.into_body();
                let mut bytes = Zeroizing::new(Vec::with_capacity(4096));
                while let Some(frame) = body.frame().await {
                    let frame =
                        frame.map_err(|_| io::Error::other("credential delivery interrupted"))?;
                    let Some(data) = frame.data_ref() else {
                        return Err(io::Error::other("credential trailers unsupported"));
                    };
                    if bytes.len().saturating_add(data.len()) > 4096 {
                        return Err(io::Error::other("credential delivery exceeds header bound"));
                    }
                    bytes.extend_from_slice(data);
                }
                if bytes.is_empty() || !bytes.iter().all(|byte| (33..=126).contains(byte)) {
                    return Err(io::Error::other("invalid credential header value"));
                }
                Value::read_from(bytes.as_slice())
            };
            let (_, result) = tokio::join!(connection, operation);
            result
        })
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "credential authority deadline expired",
            )
        })?
    }
}
