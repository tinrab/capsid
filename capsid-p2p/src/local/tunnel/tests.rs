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

#[tokio::test]
async fn test_private_transport_broken_pipe_is_not_a_stdout_closure() -> Result {
    let (server, client) = duplex(64);
    drop(server);
    let mut client = Tunnel::new(client);
    client.write_all(b"dispatched bytes").await?;
    let error = client.flush().await.err().ok_or("the flush succeeded")?;
    assert_ne!(error.kind(), io::ErrorKind::BrokenPipe);
    assert!(error.to_string().contains("peer stream failed"));
    Ok(())
}

#[tokio::test]
async fn test_late_failure_after_read_half_close_is_not_successful_completion() -> Result {
    let (mut server, client) = duplex(128);
    send(&mut server, FIN, &[]).await?;
    send(&mut server, FAILED, b"failure").await?;
    let mut client = Tunnel::new(client);
    let mut bytes = Vec::new();
    client.read_to_end(&mut bytes).await?;
    client.shutdown().await?;
    assert!(client.finish().await.is_err_and(|error| failed(&error)));
    Ok(())
}

#[tokio::test]
async fn test_oversized_local_stream_frame_is_rejected_before_payload_allocation() -> Result {
    let (mut server, client) = duplex(64);
    server.write_u8(DATA).await?;
    server.write_u32(u32::MAX).await?;
    let mut client = Tunnel::new(client);
    let mut byte = [0];
    let result = client.read(&mut byte).await;
    assert_eq!(
        result.err().map(|error| error.kind()),
        Some(io::ErrorKind::InvalidInput)
    );
    Ok(())
}
