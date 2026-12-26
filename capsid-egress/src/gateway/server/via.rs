use std::{sync::Mutex, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_client::Attachment;
use capsid_core::sync::lock;
use capsid_host::{net::body::full, secret::Value, with_deadline};
use capsid_model::{InstanceId, api::valid_credential};
use hyper::{
    Method, Request, client::conn::http1::Builder as ClientBuilder, header, header::HeaderValue,
    upgrade,
};
use hyper_util::rt::TokioIo;
use tokio::task::JoinSet;
use zeroize::Zeroizing;

use crate::{
    access::{Destination, Login},
    error::{Error, Result},
    gateway::{request::MAX_HEADERS, server::MAX_BUFFER_BYTES},
    grants::MAX_CREDENTIAL_BYTES,
};

// The far end of a tunnel may be a phone.
const TUNNEL_TIMEOUT: Duration = Duration::from_secs(20);

pub(crate) fn authorization(
    login: &Login,
    instance: InstanceId,
    password: &Value,
) -> Result<HeaderValue> {
    let password = password.expose();
    if password.len() > MAX_CREDENTIAL_BYTES || !valid_credential(password) {
        return Err(Error::denied("invalid proxy credential"));
    }

    let name = login.username(instance);
    let mut pair = Zeroizing::new(Vec::with_capacity(name.len() + 1 + password.len()));
    pair.extend_from_slice(name.as_bytes());
    pair.push(b':');
    pair.extend_from_slice(password);
    let encoded = Zeroizing::new(STANDARD.encode(&pair));
    let basic = Zeroizing::new(format!("Basic {}", encoded.as_str()));
    let mut value = HeaderValue::from_str(&basic)
        .map_err(|error| Error::internal("invalid proxy credential header").with_source(error))?;
    value.set_sensitive(true);
    Ok(value)
}

// Asks the proxy for a tunnel to the destination. A refusal, which is `None`,
// says nothing to the guest of what the proxy answered.
pub(crate) async fn tunnel(
    drivers: &Mutex<JoinSet<Result<()>>>,
    proxy: Attachment,
    destination: &Destination,
    authorization: Option<HeaderValue>,
) -> Result<Option<Attachment>> {
    let lost = |error| Error::internal("the proxy ended the connection").with_source(error);
    let (mut sender, connection) = ClientBuilder::new()
        .max_headers(MAX_HEADERS)
        .max_buf_size(MAX_BUFFER_BYTES)
        .handshake(TokioIo::new(proxy))
        .await
        .map_err(lost)?;
    lock(drivers).spawn(async move { connection.with_upgrades().await.map_err(lost) });
    let authority = destination.host_header()?;
    let mut request = Request::builder()
        .method(Method::CONNECT)
        .uri(authority.as_bytes())
        .header(header::HOST, authority)
        .body(full(""))?;
    if let Some(authorization) = authorization {
        request
            .headers_mut()
            .insert(header::PROXY_AUTHORIZATION, authorization);
    }

    let opening = async {
        let reply = sender.send_request(request).await.map_err(lost)?;
        if !reply.status().is_success() {
            return Ok(None);
        }

        let upgraded = upgrade::on(reply).await.map_err(lost)?;
        Ok(Some(Box::new(TokioIo::new(upgraded)) as Attachment))
    };
    with_deadline(TUNNEL_TIMEOUT, "proxy tunnel", opening).await?
}
