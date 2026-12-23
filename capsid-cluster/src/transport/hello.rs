use std::io::Cursor;

use capsid_client::Stream;
use capsid_core::units::{KIB, bytes_usize};
use capsid_error::{Error, Result};
use tokio::io::{self, AsyncReadExt};
use tokio_rustls::rustls::server::Acceptor;

const READ_BYTES: usize = bytes_usize(4 * KIB);

// A TLS hello with every extension in use is a few kilobytes.
const MAX_HELLO_BYTES: usize = bytes_usize(64 * KIB);

// The protocols a TLS client offers, and its connection as it was before they
// were read.
pub(crate) struct Hello<S> {
    protocols: Vec<Vec<u8>>,

    pub stream: S,
}

impl<S> Hello<S> {
    pub(crate) fn offers(&self, protocol: &[u8]) -> bool {
        self.protocols.iter().any(|offered| offered == protocol)
    }
}

pub(crate) async fn read<T>(mut stream: T) -> Result<Hello<impl Stream + use<T>>>
where
    T: Stream + 'static,
{
    let mut acceptor = Acceptor::default();
    let mut seen = Vec::new();
    let mut buffer = [0; READ_BYTES];
    let protocols = loop {
        let count = stream.read(&mut buffer).await?;
        if count == 0 || seen.len() + count > MAX_HELLO_BYTES {
            return Err(Error::invalid("connection sent no complete TLS hello"));
        }

        let mut bytes = &buffer[..count];
        seen.extend_from_slice(bytes);
        while !bytes.is_empty() {
            acceptor.read_tls(&mut bytes)?;
        }

        let accepted = acceptor
            .accept()
            .map_err(|(error, _)| Error::invalid("invalid TLS hello").with_source(error))?;
        if let Some(accepted) = accepted {
            break accepted
                .client_hello()
                .alpn()
                .map_or_default(|offered| offered.map(<[u8]>::to_vec).collect());
        }
    };
    let (reader, writer) = io::split(stream);
    Ok(Hello {
        protocols,
        stream: io::join(Cursor::new(seen).chain(reader), writer),
    })
}
