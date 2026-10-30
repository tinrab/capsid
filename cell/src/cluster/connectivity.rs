//! Worker data connectivity and the shared stream bridge for incoming data streams.

use std::{io, path::Path, time::Duration};

use serde::{Deserialize, Serialize};
use tokio::net::UnixStream;
use tokio_util::sync::CancellationToken;

use super::Endpoint;

pub(super) fn configure_socket(socket: &tokio::net::TcpStream) -> io::Result<()> {
    let options = socket2::SockRef::from(socket);
    options.set_tcp_nodelay(true)?;
    options.set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(Duration::from_secs(3))
            .with_interval(Duration::from_secs(1))
            .with_retries(3),
    )?;
    // Bound stalled writes as well as idle, silently disconnected peers.
    // TCP_USER_TIMEOUT also bounds failed keepalive probes on Linux.
    options.set_tcp_user_timeout(Some(Duration::from_secs(8)))
}

/// How other roles reach this worker's data path, separate from its controller connection.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "target",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Connectivity {
    /// Management and execution control without a data ingress path.
    #[default]
    ControlOnly,
    /// Bind a private worker listener.
    Direct(Endpoint),
    /// Receive worker data through the explicitly configured host peer runtime.
    Libp2p,
}

impl Connectivity {
    /// Restore the last operator-selected data path. Absence means control only.
    pub fn load(root: &Path) -> io::Result<Self> {
        match super::private_read(&root.join("worker-connectivity.json")) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Self::ControlOnly),
            result => result,
        }
    }

    pub(super) fn ingress(self) -> bool {
        !matches!(self, Self::ControlOnly)
    }
}

pub(in crate::cluster) async fn forward<T, F>(
    mut stream: T,
    serve: impl FnOnce(UnixStream) -> F,
) -> io::Result<()>
where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    F: Future<Output = io::Result<()>>,
{
    use tokio::io::AsyncWriteExt as _;

    const DRAIN_TIMEOUT: Duration = Duration::from_secs(3);
    let (socket, mut bridge) = UnixStream::pair()?;
    let finished = CancellationToken::new();
    let stop_input = finished.clone();
    let transfer = async move {
        let result = {
            let (mut peer_read, mut peer_write) = tokio::io::split(&mut stream);
            let (mut handler_read, mut handler_write) = bridge.split();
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
            tokio::try_join!(incoming, outgoing)
        };
        // Closing the socketpair wakes the attachment owner so it can release its grant.
        drop(bridge);
        drop(stream);
        result.map(|_| ())
    };
    let serving = serve(socket);
    tokio::pin!(transfer, serving);
    tokio::select! {
        result = &mut serving => {
            // Drain the final response without waiting for input from a peer
            // whose operation has ended. A non-reading peer has a finite lease.
            finished.cancel();
            let drained = tokio::time::timeout(DRAIN_TIMEOUT, transfer).await
                .map_err(|_|io::Error::new(io::ErrorKind::TimedOut,"outbound response drain timed out"))?;
            result.and(drained)
        },
        result = &mut transfer => serving.await.and(result),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    #[tokio::test]
    async fn response_drain_releases_a_peer_that_never_reads() -> io::Result<()> {
        let (client, transport) = tokio::io::duplex(32);
        let result = tokio::time::timeout(
            Duration::from_secs(4),
            forward(transport, |mut socket| async move {
                socket.write_all(&[0x5a; 16 * 1024]).await
            }),
        )
        .await
        .map_err(io::Error::other)?;
        assert_eq!(
            result.err().map(|error| error.kind()),
            Some(io::ErrorKind::TimedOut)
        );
        drop(client);
        Ok(())
    }

    #[tokio::test]
    async fn finished_handler_does_not_wait_for_the_peers_write_half() -> io::Result<()> {
        let (mut client, transport) = tokio::io::duplex(32);
        let server = tokio::time::timeout(
            Duration::from_secs(1),
            forward(transport, |mut socket| async move {
                socket.write_all(b"finished").await
            }),
        );
        let receive = async {
            let mut response = Vec::new();
            client.read_to_end(&mut response).await?;
            Ok::<_, io::Error>(response)
        };
        let (result, response) = tokio::join!(server, receive);
        result.map_err(io::Error::other)??;
        assert_eq!(response?, b"finished");
        Ok(())
    }

    #[tokio::test]
    async fn failed_handler_releases_an_idle_peer_without_waiting_for_eof() -> io::Result<()> {
        let (client, transport) = tokio::io::duplex(32);
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            forward(transport, |_socket| async {
                Err(io::Error::from(io::ErrorKind::InvalidData))
            }),
        )
        .await
        .map_err(io::Error::other)?;
        assert_eq!(
            result.err().map(|error| error.kind()),
            Some(io::ErrorKind::InvalidData)
        );
        drop(client);
        Ok(())
    }

    #[tokio::test]
    async fn short_response_is_forwarded_after_its_handler_finishes() -> io::Result<()> {
        let expected = vec![0x5a; 16 * 1024];
        let response = &expected;
        let (mut client, transport) = tokio::io::duplex(32);
        let server = forward(transport, |mut socket| async move {
            socket.write_all(response).await?;
            socket.shutdown().await
        });
        let receive = async {
            client.shutdown().await?;
            let mut received = Vec::new();
            client.read_to_end(&mut received).await?;
            Ok::<_, io::Error>(received)
        };
        let (server, received) = tokio::join!(server, receive);
        server?;
        assert_eq!(received?, expected);
        Ok(())
    }
}
