use std::{sync::Arc, time::Duration};

use capsid_core::{Failure, find};
use capsid_host::secret::Value;
use capsid_model::api::valid_credential;
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use rustls::{client::Resumption, pki_types::ServerName};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{TlsConnector, client::TlsStream};
use zeroize::Zeroizing;

use crate::{
    access::{BrokerRoute, Hostname},
    error::{Error, Result},
    grants::MAX_CREDENTIAL_BYTES,
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) fn connector() -> Result<TlsConnector> {
    let mut config = capsid_identity::public_client().map_err(|error| {
        Error::failure(error.category(), "upstream TLS configuration failed").with_source(error)
    })?;
    config.enable_early_data = false;
    config.resumption = Resumption::disabled();
    Ok(TlsConnector::from(Arc::new(config)))
}

pub(crate) async fn connect<S: AsyncRead + AsyncWrite + Unpin>(
    connector: &TlsConnector,
    host: &Hostname,
    stream: S,
) -> Result<TlsStream<S>> {
    let name = ServerName::try_from(host.as_str().to_owned())
        .map_err(|error| Error::invalid("invalid upstream TLS identity").with_source(error))?;
    capsid_host::with_deadline(
        HANDSHAKE_TIMEOUT,
        "upstream TLS handshake",
        connector.connect(name, stream),
    )
    .await?
    .map_err(|error| {
        if find::<Failure>(&error).is_some() {
            return Error::from(error);
        }
        Error::internal("upstream TLS verification failed").with_source(error)
    })
}

pub(crate) fn inject(
    headers: &mut HeaderMap,
    route: &BrokerRoute,
    credential: Value,
) -> Result<()> {
    let bytes = credential.expose();
    if bytes.len() > MAX_CREDENTIAL_BYTES || !valid_credential(bytes) {
        return Err(Error::denied("invalid broker credential"));
    }

    let mut joined = Zeroizing::new(Vec::with_capacity(
        route.credential_prefix.len() + bytes.len(),
    ));
    joined.extend_from_slice(route.credential_prefix.as_bytes());
    joined.extend_from_slice(bytes);
    let mut value = HeaderValue::from_bytes(&joined)
        .map_err(|error| Error::internal("invalid broker credential header").with_source(error))?;
    value.set_sensitive(true);
    let name = HeaderName::from_bytes(route.credential_header.as_bytes())
        .map_err(|error| Error::internal("invalid broker credential mapping").with_source(error))?;
    headers.insert(name, value);
    Ok(())
}

pub(crate) fn response_headers(headers: &HeaderMap, route: &BrokerRoute) -> HeaderMap {
    // Never return reflected credentials, account cookies, routing fields, or
    // authentication challenges from the credential consumer to the guest.
    // A route's own list was validated against those when it was published.
    let mut selected = HeaderMap::new();
    let extra = route
        .response_headers
        .iter()
        .filter_map(|name| HeaderName::from_bytes(name.as_bytes()).ok());
    for name in [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_ENCODING,
        header::CACHE_CONTROL,
        header::RETRY_AFTER,
    ]
    .into_iter()
    .chain(extra)
    {
        // A route may list one of the fixed names, which is there already.
        if selected.contains_key(&name) {
            continue;
        }

        for value in headers.get_all(&name) {
            selected.append(name.clone(), value.clone());
        }
    }
    selected
}
