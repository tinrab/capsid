use std::{io, time::Duration};

use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, copy, split},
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
    let (mut peer_read, mut peer_write) = split(stream);
    let (mut handler_read, mut handler_write) = split(bridge);
    let incoming = async {
        tokio::select! {
            () = stop_input.cancelled() => {}
            result = copy(&mut peer_read, &mut handler_write) => {
                result?;
            }
        }
        handler_write.shutdown().await
    };
    let outgoing = async {
        copy(&mut handler_read, &mut peer_write).await?;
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
        result = &mut transfer => serving.await.and_then(|()| result.map_err(E::from)),
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use tokio::io::{AsyncReadExt as _, duplex};

    use super::*;

    #[tokio::test]
    async fn test_short_response_is_forwarded_after_its_handler_finishes() -> Result {
        let expected = vec![0x5a; 16 * 1024];
        let response = &expected;
        let (mut client, transport) = duplex(32);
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
