use std::{collections::HashSet, io};

use capsid_core::testing;
use serde_json::json;
use tokio::{io::AsyncReadExt, net::TcpListener};

use super::*;
use crate::{RegistryClient, RegistryOptions};

// Answers one connection for each reply and returns the requests it read.
async fn serve(listener: TcpListener, replies: Vec<Vec<u8>>) -> io::Result<Vec<String>> {
    let mut requests = Vec::new();
    for reply in replies {
        let (mut stream, _) = listener.accept().await?;
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await?);
        }
        requests.push(String::from_utf8_lossy(&head).to_ascii_lowercase());
        stream.write_all(&reply).await?;
        stream.shutdown().await?;
    }
    Ok(requests)
}

#[tokio::test]
async fn test_an_interrupted_download_continues_where_it_stopped() -> testing::Result {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let authority = listener.local_addr()?.to_string();
    let reply = |head: &str, body: &[u8]| {
        [
            format!("HTTP/1.1 {head}\r\nConnection: close\r\n\r\n").as_bytes(),
            body,
        ]
        .concat()
    };
    let server = tokio::spawn(serve(
        listener,
        vec![
            reply("200 OK\r\nContent-Length: 10", b"0123"),
            reply(
                "206 Partial Content\r\nContent-Length: 6\r\nContent-Range: bytes 4-9/10",
                b"456789",
            ),
            // A registry without ranges sends the blob again from its start.
            reply("200 OK\r\nContent-Length: 10", b"0123456789"),
            reply("200 OK\r\nContent-Length: 10", b"9876543210"),
        ],
    ));
    let client = RegistryClient::create(RegistryOptions {
        insecure_registries: HashSet::from([authority.clone()]),
        ..RegistryOptions::default()
    })?;
    let mut session = client.session(format!("{authority}/test/app:1").parse()?, None)?;
    let layer: Descriptor = serde_json::from_value(json!({
        "mediaType": "application/vnd.oci.image.layer.v1.tar",
        "digest": ContentDigest::of(b"0123456789"), "size": 10
    }))?;
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("layer");
    session.download(&layer, &path).await?;
    assert_eq!(fs::read(&path).await?, b"0123456789");

    fs::write(&path, b"01").await?;
    session.download(&layer, &path).await?;
    assert_eq!(fs::read(&path).await?, b"0123456789");

    // Wrong content is not kept for a later download to build on.
    fs::write(&path, b"").await?;
    assert!(session.download(&layer, &path).await.is_err());
    assert!(!path.exists());

    let requests = server.await??;
    assert!(!requests[0].contains("range:"));
    assert!(requests[1].contains("range: bytes=4-"), "{}", requests[1]);
    assert!(requests[2].contains("range: bytes=2-"), "{}", requests[2]);
    Ok(())
}
