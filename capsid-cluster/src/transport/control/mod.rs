use std::{
    future,
    sync::{Arc, OnceLock},
    time::Duration,
};

use capsid_client::Stream;
use capsid_cluster_protocol::{Binding, REQUEST_TIMEOUT};
use capsid_cluster_registry::Registry;
use capsid_error::{Error, Result};
use capsid_host::net::{DRAIN_TIMEOUT, splice};
use capsid_model::time::UnixMillis;
use capsid_p2p::PeerId;
use tokio::{
    io::{self, AsyncRead, AsyncWrite, DuplexStream},
    time,
};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

use crate::transport::{Connection, listener::serve_connection};

const AUTHORITY_INTERVAL: Duration = Duration::from_secs(2);

const BRIDGE_BUFFER_BYTES: usize = 16 * 1024;

#[derive(Clone)]
pub(crate) struct Peer {
    pub id: PeerId,
    binding: Arc<OnceLock<Binding>>,
}

impl Peer {
    pub(crate) fn new(id: PeerId) -> Self {
        Self {
            id,
            binding: Arc::new(OnceLock::new()),
        }
    }

    pub(crate) fn arm(&self, binding: Binding) {
        // Keep the first accepted authority for this connection. Enrollment and
        // binding bootstrap do not arm a lease that could interrupt their own reply.
        self.binding.get_or_init(|| binding);
    }

    async fn monitor(&self, connection: &Connection) -> Result<()> {
        loop {
            time::sleep(AUTHORITY_INTERVAL).await;
            let Some(binding) = self.binding.get() else {
                continue;
            };
            let (authority, identity) = (
                connection.authority.clone(),
                Arc::clone(&connection.identity),
            );
            let peer = self.id;
            let certificate = binding.certificate_sha256.clone();
            let current = capsid_host::with_deadline(
                AUTHORITY_INTERVAL,
                "management peer authority check",
                connection.operations.run(move || {
                    Registry::open(&authority, identity)?.authorize_peer(
                        peer,
                        &certificate,
                        UnixMillis::now(),
                    )
                }),
            )
            .await??;
            if current.generation != binding.generation {
                return Err(Error::denied("management peer authority changed"));
            }
        }
    }
}

pub(crate) async fn serve<T: Stream + 'static>(
    stream: T,
    acceptor: TlsAcceptor,
    connection: Connection,
) -> Result<()> {
    let transport = connection.transport_peer.clone();
    let monitoring = async {
        match transport {
            Some(peer) => peer.monitor(&connection).await,
            None => future::pending().await,
        }
    };
    let serving = bridge(stream, |socket| {
        serve_connection(socket, acceptor, connection.clone())
    });
    // Dropping the bridge closes physical I/O even if an upgraded handler is not
    // currently polling it. Application streams on the same peer remain independent.
    tokio::select! { result = serving => result, result = monitoring => result }
}

async fn bridge<T, F>(mut stream: T, serve: impl FnOnce(DuplexStream) -> F) -> Result<()>
where
    T: AsyncRead + AsyncWrite + Unpin,
    F: Future<Output = Result<bool>>,
{
    let (socket, mut bridge) = io::duplex(BRIDGE_BUFFER_BYTES);
    let finished = CancellationToken::new();
    let transfer = splice(&mut stream, &mut bridge, finished.clone());
    let serving = capsid_host::with_deadline(REQUEST_TIMEOUT, "management request", serve(socket));
    tokio::pin!(transfer, serving);
    tokio::select! {
        result = &mut serving => match result? {
            Ok(true) => Ok(transfer.await?),
            result => {
                finished.cancel();
                let drained =
                    capsid_host::with_deadline(DRAIN_TIMEOUT, "management response drain", transfer)
                        .await?;
                result.map(|_| ()).and_then(|()| drained.map_err(Error::from))
            }
        },
        result = &mut transfer => Ok(result?),
    }
}

#[cfg(test)]
mod tests;
