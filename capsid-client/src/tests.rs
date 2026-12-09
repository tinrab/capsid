use std::{io, time::Duration};

use capsid_core::testing::Result;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::UnixListener,
    time,
};

use crate::{Client, Error};

#[tokio::test]
async fn test_complete_control_reply_does_not_wait_for_a_peer_that_keeps_its_write_half_open()
-> Result {
    let root = tempfile::tempdir()?;
    let socket = root.path().join("api.sock");
    let listener = UnixListener::bind(&socket)?;
    let server = async {
        let (mut peer, _) = listener.accept().await?;
        let mut headers = Vec::new();
        while !headers.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
            let mut bytes = [0; 2048];
            let length = peer.read(&mut bytes).await?;
            if length == 0 || headers.len() + length > 8192 {
                return Err(io::Error::other("missing or oversized request"));
            }
            headers.extend_from_slice(&bytes[..length]);
        }
        peer.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
            .await?;
        let mut byte = [0; 1];
        let length = peer.read(&mut byte).await?;
        if length != 0 {
            return Err(io::Error::other("unexpected additional request"));
        }
        Ok::<_, io::Error>(())
    };
    let client = Client::new(socket);
    let operation = async {
        let result: serde_json::Value = client.get("/probe").await?;
        assert_eq!(result, serde_json::json!({}));
        Ok::<_, Error>(())
    };
    let (server, result) = time::timeout(Duration::from_secs(2), async {
        tokio::join!(server, operation)
    })
    .await?;
    server?;
    result?;
    Ok(())
}
