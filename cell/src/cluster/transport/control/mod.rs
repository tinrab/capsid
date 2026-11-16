use std::{
    future,
    sync::{Arc, OnceLock},
    time::Duration,
};

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, DuplexStream};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

use super::{Context, REQUEST_TIMEOUT, listener::serve_connection};
use crate::{
    client::Stream,
    cluster::{now, peers::Binding, registry::Registry},
    error::{Error, Result},
    host,
};

const AUTHORITY_INTERVAL: Duration = Duration::from_secs(2);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

const BRIDGE_BUFFER_BYTES: usize = 16 * 1024;

#[derive(Clone)]
pub(crate) struct Peer {
    pub(crate) id: cell_p2p::PeerId,
    binding: Arc<OnceLock<Binding>>,
}

impl Peer {
    pub(crate) fn new(id: cell_p2p::PeerId) -> Self {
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

    async fn monitor(&self, context: &Context) -> Result<()> {
        loop {
            tokio::time::sleep(AUTHORITY_INTERVAL).await;
            let Some(binding) = self.binding.get() else {
                continue;
            };
            let (root, identity) = (Arc::clone(&context.root), Arc::clone(&context.identity));
            let peer = self.id;
            let certificate = binding.certificate_sha256.clone();
            let current = host::with_deadline(
                AUTHORITY_INTERVAL,
                "management peer authority check",
                context.operations.run(move || {
                    Registry::open(&root.join("cluster"), &identity)?.authorize_transport_peer(
                        peer,
                        &certificate,
                        now()?,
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
    context: Context,
) -> Result<()> {
    let transport = context.transport_peer.clone();
    let monitoring = async {
        match transport {
            Some(peer) => peer.monitor(&context).await,
            None => future::pending().await,
        }
    };
    let serving = bridge(stream, |socket| {
        serve_connection(socket, acceptor, context.clone())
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
    let (socket, mut bridge) = tokio::io::duplex(BRIDGE_BUFFER_BYTES);
    let finished = CancellationToken::new();
    let stop_input = finished.clone();
    let transfer = async {
        let (mut peer_read, mut peer_write) = tokio::io::split(&mut stream);
        let (mut handler_read, mut handler_write) = tokio::io::split(&mut bridge);
        let incoming = async {
            tokio::select! {
                _ = stop_input.cancelled() => {},
                result = tokio::io::copy(&mut peer_read, &mut handler_write) => { result?; },
            }
            handler_write.shutdown().await
        };
        let outgoing = async {
            tokio::io::copy(&mut handler_read, &mut peer_write).await?;
            peer_write.shutdown().await
        };
        tokio::try_join!(incoming, outgoing).map(|_| ())
    };
    let serving = host::with_deadline(REQUEST_TIMEOUT, "management request", serve(socket));
    tokio::pin!(transfer, serving);
    tokio::select! {
        result = &mut serving => match result? {
            Ok(true) => Ok(transfer.await?),
            result => {
                finished.cancel();
                let drained =
                    host::with_deadline(DRAIN_TIMEOUT, "management response drain", transfer)
                        .await?;
                result.map(|_| ()).and(drained.map_err(Error::from))
            }
        },
        result = &mut transfer => Ok(result?),
    }
}

#[cfg(test)]
mod tests;
