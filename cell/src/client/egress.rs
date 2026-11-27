use http_body_util::{BodyExt, Full};
use hyper::{
    Method, StatusCode,
    body::Bytes,
    header::{CONNECTION, CONTENT_ENCODING, CONTENT_TYPE},
};
use zeroize::Zeroizing;
use cell_model::api::route;

use super::{Client, exchange};
use crate::{
    egress::{
        gateway::AUTHORITY_TIMEOUT,
        grants::{CredentialRequest, MAX_CREDENTIAL_BYTES},
    },
    error::{Error, Result},
    host,
    secrets::Value,
};

const CREDENTIAL_VERSION_HEADER: &str = "x-cell-credential-version";

impl Client {
    pub(crate) async fn egress_credential(&self, value: &CredentialRequest) -> Result<Value> {
        let request = exchange::build(
            self.request(Method::POST, route::EGRESS_CREDENTIAL)
                .header(CONNECTION, "close")
                .header(CONTENT_TYPE, "application/json"),
            Full::new(Bytes::from(serde_json::to_vec(value)?)),
        )?;
        host::with_deadline(AUTHORITY_TIMEOUT, "credential authority", async {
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

            read_credential(reply).await
        })
        .await?
    }
}

// Reads the credential into memory that is erased on drop, never into a
// buffer that could outlive it.
async fn read_credential(reply: exchange::Reply) -> Result<Value> {
    let exchange::Reply { response, .. } = reply;
    let mut body = response.into_body();
    let mut bytes = Zeroizing::new(Vec::with_capacity(MAX_CREDENTIAL_BYTES));
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|error| {
            Error::internal("credential delivery interrupted").with_source(error)
        })?;
        let Some(data) = frame.data_ref() else {
            return Err(Error::internal("credential trailers unsupported"));
        };
        if bytes.len().saturating_add(data.len()) > MAX_CREDENTIAL_BYTES {
            return Err(Error::internal("credential delivery exceeds header bound"));
        }

        bytes.extend_from_slice(data);
    }

    if bytes.is_empty() || !bytes.iter().all(|byte| (33..=126).contains(byte)) {
        return Err(Error::internal("invalid credential header value"));
    }
    Value::read_from(bytes.as_slice())
}
