use std::{collections::BTreeSet, io};

use capsid_core::testing::Result as Tested;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
};

use super::*;

// Answers one request with a status, and returns what it got.
async fn serve(listener: TcpListener, status: &str) -> io::Result<String> {
    let (mut stream, _) = listener.accept().await?;
    let mut request = Vec::new();
    while !request.ends_with(b"{}") {
        let mut buffer = [0; 1024];
        let count = stream.read(&mut buffer).await?;
        if count == 0 {
            break;
        }

        request.extend_from_slice(&buffer[..count]);
    }
    let answer =
        format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nlocation: http://127.0.0.1:1/\r\n\r\n");
    stream.write_all(answer.as_bytes()).await?;
    Ok(String::from_utf8_lossy(&request).into_owned())
}

#[tokio::test]
async fn test_a_sink_is_reached_only_where_the_policy_allows() -> Tested {
    let mut policy = Policy::default();
    let mut sent = Vec::new();
    for (allow, status) in [(false, "200 OK"), (true, "200 OK")] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        policy.destinations = if allow {
            [address.to_string()].into()
        } else {
            BTreeSet::from(["public".to_owned()])
        };
        let access = SinkAccess {
            url: format!("http://{address}/v1/logs"),
            headers: [("x-api-key".to_owned(), "word".to_owned())].into(),
            policy: policy.clone(),
        };
        let server = tokio::spawn(serve(listener, status));
        let result = post(&access, b"{}".to_vec()).await;
        if allow {
            let request = server.await??;
            assert!(request.starts_with("POST /v1/logs"), "{request}");
            assert!(request.contains("x-api-key: word"), "{request}");
        } else {
            server.abort();
        }
        sent.push(result.map_err(|error| error.is_busy()));
    }
    assert_eq!(sent, [Err(true), Ok(())]);
    Ok(())
}
