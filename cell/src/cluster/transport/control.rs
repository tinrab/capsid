//! Own management I/O until an HTTP upgrade ends, and fence its original authority.

use super::{super::peers::Binding, *};
use crate::client::Stream;
use std::future;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, DuplexStream};
use tokio_util::sync::CancellationToken;

const AUTHORITY_INTERVAL: Duration = Duration::from_secs(2);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone)]
pub(super) struct Peer {
    pub id: cell_p2p::PeerId,
    binding: Arc<OnceLock<Binding>>,
}

impl Peer {
    pub fn new(id: cell_p2p::PeerId) -> Self {
        Self {
            id,
            binding: Arc::new(OnceLock::new()),
        }
    }

    pub fn arm(&self, binding: Binding) {
        // Keep the first accepted authority for this connection. Enrollment and
        // binding bootstrap do not arm a lease that could interrupt their own reply.
        self.binding.get_or_init(|| binding);
    }

    async fn monitor(&self, context: &Context) -> io::Result<()> {
        loop {
            tokio::time::sleep(AUTHORITY_INTERVAL).await;
            let Some(binding) = self.binding.get() else {
                continue;
            };
            let (root, identity) = (Arc::clone(&context.root), Arc::clone(&context.identity));
            let peer = self.id;
            let certificate = binding.certificate_sha256.clone();
            let current = tokio::time::timeout(
                AUTHORITY_INTERVAL,
                context.operations.run(move || {
                    Registry::open(&root.join("cluster"), &identity)?.authorize_transport_peer(
                        peer,
                        &certificate,
                        now()?,
                    )
                }),
            )
            .await
            .map_err(io::Error::other)??;
            if current.generation != binding.generation {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "management peer authority changed",
                ));
            }
        }
    }
}

pub(super) async fn serve<T: Stream + 'static>(
    stream: T,
    acceptor: TlsAcceptor,
    context: Context,
) -> io::Result<()> {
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

async fn bridge<T, F>(mut stream: T, serve: impl FnOnce(DuplexStream) -> F) -> io::Result<()>
where
    T: AsyncRead + AsyncWrite + Unpin,
    F: Future<Output = io::Result<bool>>,
{
    let (socket, mut bridge) = tokio::io::duplex(16 * 1024);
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
    let serving = tokio::time::timeout(REQUEST_TIMEOUT, serve(socket));
    tokio::pin!(transfer, serving);
    tokio::select! {
        result = &mut serving => {
            match result.map_err(io::Error::other)? {
                Ok(true) => transfer.await,
                result => {
                    finished.cancel();
                    let drained = tokio::time::timeout(DRAIN_TIMEOUT, transfer).await.map_err(|_| {
                        io::Error::new(io::ErrorKind::TimedOut, "management response drain timed out")
                    })?;
                    result.map(|_| ()).and(drained)
                }
            }
        },
        result = &mut transfer => result,
    }
}

#[cfg(test)]
mod tests;
