use std::{io, path::Path, time::Duration};

use cell_model::Category;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt as _},
    net::UnixStream,
};
use tokio_util::sync::CancellationToken;
use cell_model::cluster::Endpoint;

use crate::{error::Result, host};

const KEEPALIVE_IDLE: Duration = Duration::from_secs(3);

const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(1);

const USER_TIMEOUT: Duration = Duration::from_secs(8);

pub(crate) fn configure_socket(socket: &tokio::net::TcpStream) -> io::Result<()> {
    let options = socket2::SockRef::from(socket);
    options.set_tcp_nodelay(true)?;
    options.set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(KEEPALIVE_IDLE)
            .with_interval(KEEPALIVE_INTERVAL)
            .with_retries(3),
    )?;
    // Bound stalled writes as well as idle, silently disconnected peers.
    // TCP_USER_TIMEOUT also bounds failed keepalive probes on Linux.
    options.set_tcp_user_timeout(Some(USER_TIMEOUT))
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "target",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Connectivity {
    #[default]
    ControlOnly,

    Direct(Endpoint),

    Libp2p,
}

impl Connectivity {
    pub fn load(root: &Path) -> Result<Self> {
        match super::private_read(&root.join("worker-connectivity.json")) {
            Err(error) if error.category() == Category::NotFound => Ok(Self::ControlOnly),
            result => result,
        }
    }

    pub(crate) fn ingress(self) -> bool {
        !matches!(self, Self::ControlOnly)
    }
}

pub(crate) const DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) async fn splice<T, B>(
    stream: &mut T,
    bridge: &mut B,
    stop_input: CancellationToken,
) -> io::Result<()>
where
    T: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut peer_read, mut peer_write) = tokio::io::split(stream);
    let (mut handler_read, mut handler_write) = tokio::io::split(bridge);
    let incoming = async {
        tokio::select! {
            _ = stop_input.cancelled() => {}
            result = tokio::io::copy(&mut peer_read, &mut handler_write) => {
                result?;
            }
        }
        handler_write.shutdown().await
    };
    let outgoing = async {
        tokio::io::copy(&mut handler_read, &mut peer_write).await?;
        peer_write.shutdown().await
    };
    tokio::try_join!(incoming, outgoing).map(|_| ())
}

pub(crate) async fn forward<T, F, E>(
    mut stream: T,
    serve: impl FnOnce(UnixStream) -> F,
) -> std::result::Result<(), E>
where
    T: AsyncRead + AsyncWrite + Unpin,
    F: Future<Output = std::result::Result<(), E>>,
    E: From<io::Error>,
{
    let (socket, mut bridge) = UnixStream::pair()?;
    let finished = CancellationToken::new();
    let stop_input = finished.clone();
    let transfer = async move {
        let result = splice(&mut stream, &mut bridge, stop_input).await;
        // Closing the socketpair wakes the attachment owner so it can release its grant.
        drop(bridge);
        drop(stream);
        result
    };
    let serving = serve(socket);
    tokio::pin!(transfer, serving);
    tokio::select! {
        result = &mut serving => {
            // Drain the final response without waiting for input from a peer
            // whose operation has ended. A non-reading peer has a finite lease.
            finished.cancel();
            let drained = host::with_deadline(DRAIN_TIMEOUT, "outbound response drain", transfer);
            result.and(drained.await?.map_err(E::from))
        },
        result = &mut transfer => serving.await.and(result.map_err(E::from)),
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt as _;

    use super::*;

    #[tokio::test]
    async fn test_response_drain_releases_a_peer_that_never_reads() -> io::Result<()> {
        let (client, transport) = tokio::io::duplex(32);
        let result = tokio::time::timeout(
            Duration::from_secs(4),
            forward(transport, |mut socket| async move {
                socket.write_all(&[0x5a; 16 * 1024]).await
            }),
        )
        .await?;
        assert_eq!(
            result.err().map(|error| error.kind()),
            Some(io::ErrorKind::TimedOut)
        );
        drop(client);
        Ok(())
    }

    #[tokio::test]
    async fn test_finished_handler_does_not_wait_for_the_peers_write_half() -> io::Result<()> {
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
        result??;
        assert_eq!(response?, b"finished");
        Ok(())
    }

    #[tokio::test]
    async fn test_failed_handler_releases_an_idle_peer_without_waiting_for_eof() -> io::Result<()> {
        let (client, transport) = tokio::io::duplex(32);
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            forward(transport, |_socket| async {
                Err(io::Error::from(io::ErrorKind::InvalidData))
            }),
        )
        .await?;
        assert_eq!(
            result.err().map(|error| error.kind()),
            Some(io::ErrorKind::InvalidData)
        );
        drop(client);
        Ok(())
    }

    #[tokio::test]
    async fn test_short_response_is_forwarded_after_its_handler_finishes() -> io::Result<()> {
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
