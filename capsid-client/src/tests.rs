use std::{io, sync::Arc, time::Duration};

use capsid_core::testing::Result;
use capsid_host::net::{self, Upgrade, body, hop::Switch};
use hyper::{
    Request,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _, duplex},
    net::UnixListener,
    time,
};

use crate::{Client, Error, forward::Forwarder};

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

// Accepts one connection, reads its request's head, and answers with `answer`.
async fn answer_once(listener: &UnixListener, answer: &[u8]) -> io::Result<String> {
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
    peer.write_all(answer).await?;
    Ok(String::from_utf8_lossy(&headers).to_lowercase())
}

#[tokio::test]
async fn test_a_guest_client_sends_requests_and_attachments_under_the_guest_apis_path() -> Result {
    let root = tempfile::tempdir()?;
    let socket = root.path().join("capsid.sock");
    let listener = UnixListener::bind(&socket)?;
    let client = Client::guest(socket);
    let operation = async {
        let _: serde_json::Value = client.get("/v1/workloads?limit=1").await?;
        Ok::<_, Error>(())
    };
    let (headers, result) = time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            answer_once(&listener, b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}"),
            operation
        )
    })
    .await?;
    result?;
    assert!(headers?.starts_with("get /v1/api/workloads?limit=1 http/1.1\r\n"));

    let switched = b"HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: capsid-exec-v1\r\n\r\n";
    let (headers, attached) = time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            answer_once(&listener, switched),
            client.attach_exec("/v1/instances/box/exec")
        )
    })
    .await?;
    attached?;
    let headers = headers?;
    assert!(headers.starts_with("get /v1/api/instances/box/exec http/1.1\r\n"));
    assert!(headers.contains("upgrade: capsid-exec-v1\r\n"));
    Ok(())
}

#[tokio::test]
async fn test_a_forwarded_upgrade_joins_the_callers_connection_to_the_daemons() -> Result {
    let root = tempfile::tempdir()?;
    let socket = root.path().join("api.sock");
    let listener = UnixListener::bind(&socket)?;
    // A daemon that switches to an echo of what comes after the request.
    let daemon = async {
        let (mut peer, _) = listener.accept().await?;
        let mut headers = Vec::new();
        while !headers.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
            let mut bytes = [0; 2048];
            let length = peer.read(&mut bytes).await?;
            if length == 0 {
                return Err(io::Error::other("missing request"));
            }
            headers.extend_from_slice(&bytes[..length]);
        }
        peer.write_all(
            b"HTTP/1.1 101 Switching Protocols\r\nconnection: upgrade\r\nupgrade: echo\r\n\r\n",
        )
        .await?;
        let mut bytes = [0; 4];
        peer.read_exact(&mut bytes).await?;
        peer.write_all(&bytes).await?;
        Ok::<_, io::Error>(headers)
    };
    let forwarder = Arc::new(Forwarder::new(Client::new(socket)));
    let service = service_fn(move |mut request: Request<Incoming>| {
        let forwarder = Arc::clone(&forwarder);
        async move {
            let switch = Switch::take(&mut request)
                .ok_or_else(|| Error::invalid("the request asks for no upgrade"))?;
            let (parts, _) = request.into_parts();
            let (response, switched) = forwarder
                .upgrade(&Request::from_parts(parts, Bytes::new()), switch)
                .await?;
            let switched =
                switched.ok_or_else(|| Error::internal("the daemon switched no protocols"))?;
            tokio::spawn(switched.relay());
            Ok::<_, Error>(response)
        }
    });
    let (near, far) = duplex(1024);
    tokio::spawn(
        http1::Builder::new()
            .serve_connection(TokioIo::new(far), service)
            .with_upgrades(),
    );
    let caller = async {
        let request = net::upgrade_request(Request::builder(), "echo")
            .uri("/v1/instances/box/exec")
            .body(body::empty())?;
        let mut sender = net::handshake(near).await?;
        let Upgrade::Switched(mut upgraded) = net::upgrade(&mut sender, request, "echo").await?
        else {
            return Err("the forwarder refused the upgrade".into());
        };
        upgraded.write_all(b"ping").await?;
        let mut bytes = [0; 4];
        upgraded.read_exact(&mut bytes).await?;
        Result::<_>::Ok(bytes)
    };
    let (headers, echoed) = time::timeout(Duration::from_secs(2), async {
        tokio::join!(daemon, caller)
    })
    .await?;
    let headers = String::from_utf8(headers?)?.to_lowercase();
    assert!(headers.contains("upgrade: echo\r\n"), "{headers}");
    assert_eq!(&echoed?, b"ping");
    Ok(())
}
