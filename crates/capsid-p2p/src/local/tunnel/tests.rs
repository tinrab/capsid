use capsid_core::{find, testing::Result};
use tokio::io::duplex;

use super::*;

#[tokio::test]
async fn test_binary_half_close_keeps_upload_open_and_observes_completion() -> Result {
    let (mut local, client) = duplex(64);
    let (mut remote, mut application) = duplex(64);
    let server = tokio::spawn(async move { serve(&mut local, &mut remote).await });
    let app = tokio::spawn(async move {
        application.write_all(b"reply\0\xff").await?;
        application.shutdown().await?;
        let mut bytes = Vec::new();
        application.read_to_end(&mut bytes).await?;
        assert_eq!(bytes, b"upload after remote half-close\0\xff");
        Ok::<_, io::Error>(())
    });
    let mut client = Tunnel::new(client);
    let mut reply = Vec::new();
    client.read_to_end(&mut reply).await?;
    assert_eq!(reply, b"reply\0\xff");
    client
        .write_all(b"upload after remote half-close\0\xff")
        .await?;
    client.shutdown().await?;
    client.finish().await?;
    app.await??;
    server.await??;
    Ok(())
}

fn failed(error: &io::Error) -> bool {
    matches!(find::<Error>(error), Some(Error::StreamFailed))
}

struct FailedPeer;

impl AsyncRead for FailedPeer {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
    }
}

impl AsyncWrite for FailedPeer {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(bytes.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn test_peer_io_failure_is_an_error_instead_of_successful_eof() -> Result {
    let (mut local, client) = duplex(128);
    let server = tokio::spawn(async move { serve(&mut local, &mut FailedPeer).await });
    let mut client = Tunnel::new(client);
    let mut bytes = Vec::new();
    let result = client.read_to_end(&mut bytes).await;
    assert!(result.is_err_and(|error| failed(&error)));
    server.await??;
    Ok(())
}
