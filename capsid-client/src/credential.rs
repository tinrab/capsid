use std::time::Duration;

use capsid_host::with_deadline;
use capsid_model::api::route;
use http_body_util::{BodyExt, Full};
use hyper::{
    Method, StatusCode,
    body::Bytes,
    header::{CONNECTION, CONTENT_ENCODING, CONTENT_TYPE},
};
use serde::Serialize;
use zeroize::Zeroizing;

use crate::{Client, Error, Result, exchange};

const CREDENTIAL_VERSION_HEADER: &str = "x-capsid-credential-version";

impl Client {
    // The credential bytes the egress authority releases, held in memory that
    // is erased on drop.
    pub async fn egress_credential(
        &self,
        value: &impl Serialize,
        timeout: Duration,
        limit: usize,
    ) -> Result<Zeroizing<Vec<u8>>> {
        let request = exchange::build(
            self.request(Method::POST, route::EGRESS_CREDENTIAL)
                .header(CONNECTION, "close")
                .header(CONTENT_TYPE, "application/json"),
            Full::new(Bytes::from(serde_json::to_vec(value)?)),
        )?;
        with_deadline(timeout, "credential authority", async {
            let reply = self.exchange(request).await?;
            if reply.status() != StatusCode::OK {
                return Err(reply.rejection().await);
            }

            let headers = reply.response.headers();
            if headers
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                != Some("application/octet-stream")
                || headers
                    .get(CREDENTIAL_VERSION_HEADER)
                    .and_then(|value| value.to_str().ok())
                    != Some("1")
                || headers.contains_key(CONTENT_ENCODING)
            {
                return Err(Error::internal("invalid credential authority response"));
            }

            read_credential(reply, limit).await
        })
        .await?
    }
}

// Reads the credential into memory that is erased on drop, never into a
// buffer that could outlive it.
async fn read_credential(reply: exchange::Reply, limit: usize) -> Result<Zeroizing<Vec<u8>>> {
    let exchange::Reply { response, .. } = reply;
    let mut body = response.into_body();
    let mut bytes = Zeroizing::new(Vec::with_capacity(limit));
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|error| {
            Error::internal("credential delivery interrupted").with_source(error)
        })?;
        let Some(data) = frame.data_ref() else {
            return Err(Error::internal("credential trailers unsupported"));
        };
        if bytes.len().saturating_add(data.len()) > limit {
            return Err(Error::internal("credential delivery exceeds header bound"));
        }

        bytes.extend_from_slice(data);
    }

    if bytes.is_empty() || !bytes.iter().all(|byte| (33..=126).contains(byte)) {
        return Err(Error::internal("invalid credential header value"));
    }
    Ok(bytes)
}
