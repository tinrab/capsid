use std::{sync::Arc, time::Duration};

use capsid_core::{Failure, find};
use capsid_model::egress::host::Hostname;
use rustls::{ClientConfig, client::Resumption, pki_types::ServerName};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::OnceCell,
    task,
};
use tokio_rustls::{TlsConnector, client::TlsStream};

use crate::error::{Error, Result};

pub(crate) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

const HTTP_1: &[u8] = b"http/1.1";

const HTTP_2: &[u8] = b"h2";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Protocol {
    Http1,

    Http2,
}

impl Protocol {
    pub(crate) fn from_name(name: &[u8]) -> Option<Self> {
        match name {
            HTTP_1 => Some(Self::Http1),
            HTTP_2 => Some(Self::Http2),
            _ => None,
        }
    }

    pub(crate) fn name(self) -> Vec<u8> {
        match self {
            Self::Http1 => HTTP_1.to_vec(),
            Self::Http2 => HTTP_2.to_vec(),
        }
    }
}

// Opens TLS to hosts outside, with the roots of this host.
#[derive(Default)]
pub(crate) struct Connector(OnceCell<Arc<ClientConfig>>);

impl Connector {
    #[cfg(test)]
    pub(crate) fn with(config: ClientConfig) -> Self {
        Self(OnceCell::new_with(Some(Arc::new(config))))
    }

    async fn config(&self) -> Result<&Arc<ClientConfig>> {
        self.0
            .get_or_try_init(|| async {
                task::spawn_blocking(|| {
                    let mut config = capsid_identity::public_client().map_err(|error| {
                        Error::failure(error.category(), "upstream TLS configuration failed")
                            .with_source(error)
                    })?;
                    config.enable_early_data = false;
                    config.resumption = Resumption::disabled();
                    Ok(Arc::new(config))
                })
                .await?
            })
            .await
    }

    // Offers `protocols` and answers with the one that the host chose, which
    // is HTTP/1.1 if it chose none.
    pub(crate) async fn connect<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        host: &Hostname,
        protocols: &[Protocol],
        stream: S,
    ) -> Result<(TlsStream<S>, Protocol)> {
        let mut config = ClientConfig::clone(self.config().await?);
        config.alpn_protocols = protocols.iter().map(|protocol| protocol.name()).collect();
        let name = ServerName::try_from(host.as_str().to_owned())
            .map_err(|error| Error::invalid("invalid upstream TLS identity").with_source(error))?;
        let stream = capsid_host::with_deadline(
            HANDSHAKE_TIMEOUT,
            "upstream TLS handshake",
            TlsConnector::from(Arc::new(config)).connect(name, stream),
        )
        .await?
        .map_err(|error| {
            if find::<Failure>(&error).is_some() {
                return Error::from(error);
            }
            Error::internal("upstream TLS verification failed").with_source(error)
        })?;
        let protocol = stream
            .get_ref()
            .1
            .alpn_protocol()
            .and_then(Protocol::from_name)
            .unwrap_or(Protocol::Http1);
        Ok((stream, protocol))
    }
}
