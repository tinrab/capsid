use std::{io, time::Duration};

use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt as _},
    net::UnixStream,
};
use tokio_util::sync::CancellationToken;

use crate::{Error, with_deadline};

pub const DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

pub async fn splice<T, B>(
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
            () = stop_input.cancelled() => {}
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

pub async fn serve_bridged<T, F, E>(
    mut stream: T,
    serve: impl FnOnce(UnixStream) -> F,
) -> Result<(), E>
where
    T: AsyncRead + AsyncWrite + Unpin,
    F: Future<Output = Result<(), E>>,
    E: From<io::Error> + From<Error>,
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
            let drained = with_deadline(DRAIN_TIMEOUT, "outbound response drain", transfer);
            result.and(drained.await?.map_err(E::from))
        },
        result = &mut transfer => serving.await.and(result.map_err(E::from)),
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::{Category, testing::Result};
    use tokio::io::AsyncReadExt as _;

    use super::*;

    #[tokio::test]
    async fn test_response_drain_releases_a_peer_that_never_reads() -> Result {
        let (client, transport) = tokio::io::duplex(32);
        let result = tokio::time::timeout(
            Duration::from_secs(4),
            serve_bridged(transport, |mut socket| async move {
                Ok::<_, Error>(socket.write_all(&[0x5a; 16 * 1024]).await?)
            }),
        )
        .await?;
        assert_eq!(
            result.err().map(|error| error.category()),
            Some(Category::TimedOut)
        );
        drop(client);
        Ok(())
    }

    #[tokio::test]
    async fn test_finished_handler_does_not_wait_for_the_peers_write_half() -> Result {
        let (mut client, transport) = tokio::io::duplex(32);
        let server = tokio::time::timeout(
            Duration::from_secs(1),
            serve_bridged(transport, |mut socket| async move {
                Ok::<_, Error>(socket.write_all(b"finished").await?)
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
    async fn test_failed_handler_releases_an_idle_peer_without_waiting_for_eof() -> Result {
        let (client, transport) = tokio::io::duplex(32);
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            serve_bridged(transport, |_socket| async {
                Err::<(), _>(Error::invalid("handler failed"))
            }),
        )
        .await?;
        assert_eq!(
            result.err().map(|error| error.category()),
            Some(Category::InvalidInput)
        );
        drop(client);
        Ok(())
    }

    #[tokio::test]
    async fn test_short_response_is_forwarded_after_its_handler_finishes() -> Result {
        let expected = vec![0x5a; 16 * 1024];
        let response = &expected;
        let (mut client, transport) = tokio::io::duplex(32);
        let server = serve_bridged(transport, |mut socket| async move {
            socket.write_all(response).await?;
            Ok::<_, Error>(socket.shutdown().await?)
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
