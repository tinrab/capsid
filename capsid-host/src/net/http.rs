use std::str::FromStr;

use hyper::{
    Request, Response, StatusCode,
    body::{Body, Incoming},
    client::conn::http1::SendRequest,
    header::{AsHeaderName, CONNECTION, HeaderMap, HeaderValue, UPGRADE},
    http::request,
    upgrade::{self, Upgraded},
};
use hyper_util::rt::TokioIo;

use crate::error::{Error, Result};

// A request header parsed as `T`. A repeated header, or one that is not
// visible text or does not parse, is invalid.
pub fn header<T: FromStr>(
    headers: &HeaderMap,
    name: impl AsHeaderName,
    what: &str,
) -> Result<Option<T>> {
    let invalid = || Error::invalid(format!("invalid {what}"));
    let mut values = headers.get_all(name).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(Error::invalid(format!("duplicate {what}")));
    }
    value
        .to_str()
        .ok()
        .and_then(|value| value.parse().ok())
        .map(Some)
        .ok_or_else(invalid)
}

pub fn upgrade_request(builder: request::Builder, protocol: &str) -> request::Builder {
    builder
        .header(CONNECTION, "upgrade")
        .header(UPGRADE, protocol)
}

pub fn switching_protocols<B: Default>(protocol: &'static str) -> Response<B> {
    switching_to(HeaderValue::from_static(protocol))
}

pub fn switching_to<B: Default>(protocol: HeaderValue) -> Response<B> {
    let mut response = Response::new(B::default());
    *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    let headers = response.headers_mut();
    headers.insert(CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert(UPGRADE, protocol);
    response
}

pub enum Upgrade {
    Switched(TokioIo<Upgraded>),

    // The server answered without switching to the protocol.
    Refused(Response<Incoming>),
}

// Sends an upgrade request for `protocol` on an HTTP/1 connection, whose
// driver must run `with_upgrades`.
pub async fn upgrade<B>(
    sender: &mut SendRequest<B>,
    request: Request<B>,
    protocol: &str,
) -> Result<Upgrade>
where
    B: Body + 'static,
{
    let mut response = sender
        .send_request(request)
        .await
        .map_err(|error| Error::internal("HTTP upgrade request failed").with_source(error))?;
    if response.status() != StatusCode::SWITCHING_PROTOCOLS
        || response
            .headers()
            .get(UPGRADE)
            .is_none_or(|value| value != protocol)
    {
        return Ok(Upgrade::Refused(response));
    }

    let upgraded = upgrade::on(&mut response)
        .await
        .map_err(|error| Error::internal("HTTP upgrade failed").with_source(error))?;
    Ok(Upgrade::Switched(TokioIo::new(upgraded)))
}
