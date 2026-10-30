//! Fixed-upstream TLS and narrowly forwarded request/response metadata.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use axum::http::{HeaderMap, HeaderName, HeaderValue, header};
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{TlsConnector, client::TlsStream};
use zeroize::Zeroizing;

use crate::egress::access::BrokerRoute;

pub(super) fn connector() -> io::Result<TlsConnector> {
    let certificates = rustls_native_certs::load_native_certs();
    let mut roots = rustls::RootCertStore::empty();
    for certificate in certificates.certs {
        roots
            .add(certificate)
            .map_err(|_| io::Error::other("invalid broker TLS trust roots"))?;
    }
    if roots.is_empty() {
        return Err(io::Error::other("broker TLS trust roots unavailable"));
    }
    let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| io::Error::other("broker TLS configuration failed"))?
    .with_root_certificates(roots)
    .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config.enable_early_data = false;
    config.resumption = rustls::client::Resumption::disabled();
    Ok(TlsConnector::from(Arc::new(config)))
}

pub(super) async fn connect<S: AsyncRead + AsyncWrite + Unpin>(
    connector: &TlsConnector,
    route: &BrokerRoute,
    stream: S,
) -> io::Result<TlsStream<S>> {
    let name = ServerName::try_from(route.upstream.host.as_str().to_owned())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid broker TLS identity"))?;
    tokio::time::timeout(Duration::from_secs(3), connector.connect(name, stream))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "broker TLS handshake timed out"))?
        .map_err(|error| {
            if crate::error::Category::retained(&error).is_some() {
                return error;
            }
            io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "broker TLS verification failed",
            )
        })
}

pub(super) fn inject(
    headers: &mut HeaderMap,
    route: &BrokerRoute,
    credential: crate::secrets::Value,
) -> io::Result<()> {
    let bytes = credential.expose();
    if bytes.is_empty() || bytes.len() > 4096 || !bytes.iter().all(|byte| (33..=126).contains(byte))
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "invalid broker credential",
        ));
    }
    let mut joined = Zeroizing::new(Vec::with_capacity(
        route.credential_prefix.len() + bytes.len(),
    ));
    joined.extend_from_slice(route.credential_prefix.as_bytes());
    joined.extend_from_slice(bytes);
    let mut value = HeaderValue::from_bytes(&joined)
        .map_err(|_| io::Error::other("invalid broker credential header"))?;
    value.set_sensitive(true);
    let name = HeaderName::from_bytes(route.credential_header.as_bytes())
        .map_err(|_| io::Error::other("invalid broker credential mapping"))?;
    headers.insert(name, value);
    Ok(())
}

pub(super) fn response_headers(headers: &HeaderMap, route: &BrokerRoute) -> HeaderMap {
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
        for value in headers.get_all(&name) {
            selected.append(name.clone(), value.clone());
        }
    }
    selected
}
