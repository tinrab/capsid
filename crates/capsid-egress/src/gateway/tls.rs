use std::{sync::Arc, time::Duration};

use capsid_core::{Failure, find};
use capsid_model::egress::host::Hostname;
use rustls::{client::Resumption, pki_types::ServerName};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{TlsConnector, client::TlsStream};

use crate::error::{Error, Result};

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
