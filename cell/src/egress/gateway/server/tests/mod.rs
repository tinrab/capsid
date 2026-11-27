mod lifecycle;

use cell_model::EgressGrantId;
use tokio::io::AsyncReadExt as _;

use super::*;
use crate::{egress::gateway::authority_error, error::io_category, store::StoreError, testing};

#[test]
fn test_quota_and_unavailable_authority_retain_distinct_outcomes_across_transport_hops()
-> testing::Result {
    for (error, category, code) in [
        (
            StoreError::quota_exceeded("restricted budget exhausted"),
            Category::QuotaExceeded,
            "quota_exceeded",
        ),
        (
            StoreError::busy("accounting handlers full"),
            Category::Busy,
            "authority_unavailable",
        ),
    ] {
        let boundary = Error::from(error);
        // Controller -> worker -> local helper, including plain-text adapter errors.
        let remote: io::Error =
            Error::response(category.status(), &serde_json::to_vec(&boundary)?).into();
        assert_eq!(io_category(&remote), category);
        let remote = io::Error::other(io::Error::other(remote));
        assert_eq!(io_category(&remote), category);
        let local = Error::response(
            io_category(&remote).status(),
            b"authority denied or unavailable",
        );
        let response = rejection(&local);
        assert_eq!(response.status().as_u16(), category.status());
        assert_eq!(response.headers()["x-cell-egress-error"], code);
    }
    Ok(())
}

#[test]
fn test_missing_authority_socket_is_unavailable_while_a_missing_grant_keeps_its_category() {
    let missing_socket = authority_error(io::Error::from(io::ErrorKind::NotFound).into());
    assert_eq!(
        rejection(&missing_socket).status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let missing_grant = authority_error(Error::new(Category::NotFound, "grant not found"));
    assert_eq!(missing_grant.category(), Category::NotFound);
}

#[tokio::test]
async fn test_lost_admission_reply_is_fenced_even_when_the_adapter_reports_unavailable()
-> testing::Result {
    use crate::egress::{
        gateway::Authorized,
        grants::{Reservation, Response},
    };

    struct LostReply(Mutex<Option<Reservation>>);

    impl Authority for LostReply {
        async fn request(&self, action: Action) -> Result<Authorized> {
            let mut stored = lock(&self.0);
            match action {
                Action::Reserve { id, target } => {
                    *stored = Some(Reservation {
                        id,
                        target,
                        grant: EgressGrantId::new(),
                        bytes: 0,
                        state: OperationState::Admitted,
                        deadline_ms: 31_000,
                        idle_seconds: 5,
                    });
                    // Admission committed but its response was lost on the way
                    // through the enrolled worker's local authority adapter.
                    Err(Error::busy("authority unavailable"))
                }
                Action::Cancel { id, target } => {
                    let operation = stored
                        .as_mut()
                        .ok_or_else(|| Error::internal("missing admission"))?;
                    if operation.id != id || operation.target != target {
                        return Err(Error::internal("cleanup changed the operation identity"));
                    }
                    operation.state = OperationState::Closed {
                        outcome: Outcome::Cancelled,
                    };
                    Ok(Authorized {
                        sent_at: Instant::now(),
                        response: Response {
                            now_ms: 1000,
                            reply: Reply::Reservation(operation.clone()),
                        },
                    })
                }
                _ => Err(Error::internal("unexpected authority operation")),
            }
        }
    }
    let authority = Arc::new(LostReply(Mutex::new(None)));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let upstreams = Arc::new(Upstreams {
        resolver: Resolver::create(
            std::net::SocketAddrV4::new(std::net::Ipv4Addr::new(1, 1, 1, 1), 53),
            Vec::new(),
            Default::default(),
        )?,
        brokers: Default::default(),
        tls: None,
        proxy: cell_protocol::network::PROXY_ADDRESS.to_owned(),
    });
    let (available, alive) = watch::channel(true);
    let pending = Arc::new(Mutex::new(Vec::new()));
    let server = async {
        let (stream, _) = listener.accept().await?;
        connection(
            stream,
            upstreams,
            Arc::clone(&authority),
            alive,
            CancellationToken::new(),
            Arc::clone(&pending),
        )
        .await
    };
    let client = async {
        let mut stream = TcpStream::connect(address).await?;
        stream.write_all(b"GET http://example.com/ HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n").await?;
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).await?;
        assert!(bytes.starts_with(b"HTTP/1.1 503"));
        Ok::<_, io::Error>(())
    };
    let (server, client) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(server, client)
    })
    .await?;
    server?;
    client?;
    drop(available);
    assert!(matches!(
        lock(&authority.0)
            .as_ref()
            .ok_or("admission was never received")?
            .state,
        OperationState::Closed {
            outcome: Outcome::Cancelled
        }
    ));
    assert!(lock(&pending).is_empty());
    Ok(())
}

#[tokio::test]
async fn test_tunnel_half_close_cannot_hold_the_other_direction_open_indefinitely()
-> testing::Result {
    let (guest, mut client) = tokio::io::duplex(128);
    let (upstream, mut application) = tokio::io::duplex(128);
    let forwarding = relay(guest, upstream);
    let application = async {
        application.write_all(b"response").await?;
        application.shutdown().await?;
        // Keep its read half alive while the guest keeps its write half alive.
        let mut byte = [0; 1];
        application.read(&mut byte).await
    };
    let client = async {
        let mut bytes = [0; 8];
        client.read_exact(&mut bytes).await?;
        assert_eq!(&bytes, b"response");
        let mut byte = [0; 1];
        assert_eq!(client.read(&mut byte).await?, 0);
        tokio::time::sleep(Duration::from_secs(5)).await;
        Ok::<_, io::Error>(())
    };
    tokio::pin!(application, client, forwarding);
    let result = tokio::select! {
        result = &mut forwarding => result,
        _ = &mut application => return Err("application closed before the drain".into()),
        _ = &mut client => return Err("client closed before the bounded drain".into()),
        _ = tokio::time::sleep(Duration::from_secs(2)) => return Err("drain deadline passed".into()),
    };
    let error = result
        .err()
        .ok_or("unbounded half-close reported complete")?;
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    Ok(())
}
