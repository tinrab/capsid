use std::{future::Future, pin::Pin, time::Duration};

use bytes::{Bytes, BytesMut};
use capsid_core::units::{MIB, bytes_usize};
use http::Request;
use http_body_util::{BodyExt, Full};
use instant_acme::{BodyWrapper, BytesResponse, HttpClient};
use reqwest::{Certificate, Client, redirect::Policy};

use crate::error::{Error, Result};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

// An ACME reply is a JSON object or a certificate chain.
const MAX_RESPONSE_BYTES: usize = bytes_usize(MIB);

// Carries the requests of `instant-acme` over the workspace's client, which
// takes extra roots from memory.
pub(crate) struct Http(Client);

impl Http {
    pub(crate) fn create(roots: Option<&str>) -> Result<Self> {
        let mut builder = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .connect_timeout(CONNECT_TIMEOUT)
            .redirect(Policy::none());
        if let Some(roots) = roots {
            let roots = Certificate::from_pem_bundle(roots.as_bytes()).map_err(Error::Roots)?;
            builder = builder.tls_certs_merge(roots);
        }
        Ok(Self(builder.build().map_err(Error::Client)?))
    }
}

impl HttpClient for Http {
    fn request(
        &self,
        request: Request<BodyWrapper<Bytes>>,
    ) -> Pin<Box<dyn Future<Output = Result<BytesResponse, instant_acme::Error>> + Send>> {
        let client = self.0.clone();
        Box::pin(async move {
            send(&client, request)
                .await
                .map_err(|error| instant_acme::Error::Other(Box::new(error)))
        })
    }
}

async fn send(client: &Client, request: Request<BodyWrapper<Bytes>>) -> Result<BytesResponse> {
    let (parts, body) = request.into_parts();
    let body = match body.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(never) => match never {},
    };
    let request =
        reqwest::Request::try_from(Request::from_parts(parts, body)).map_err(Error::Client)?;
    let mut response = client.execute(request).await.map_err(Error::Request)?;
    let mut bytes = BytesMut::new();
    while let Some(chunk) = response.chunk().await.map_err(Error::Request)? {
        if bytes.len() + chunk.len() > MAX_RESPONSE_BYTES {
            return Err(Error::invalid(format!(
                "the ACME CA answered with more than {MAX_RESPONSE_BYTES} bytes"
            )));
        }

        bytes.extend_from_slice(&chunk);
    }

    let mut answer = http::Response::new(Full::new(bytes.freeze()));
    *answer.status_mut() = response.status();
    *answer.headers_mut() = response.headers().clone();
    Ok(BytesResponse::from(answer))
}
