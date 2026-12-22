mod lifecycle;

use std::{
    future,
    net::{Ipv4Addr, SocketAddrV4},
};

use capsid_core::{io_category, testing};
use capsid_model::{EgressGrantId, time::UnixMillis};
use capsid_protocol::network;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    time,
};

use super::*;
use crate::gateway::authority_error;

#[test]
fn test_quota_and_unavailable_authority_retain_distinct_outcomes_across_transport_hops() {
    for (category, code) in [
        (Category::QuotaExceeded, "quota_exceeded"),
        (Category::Busy, "authority_unavailable"),
    ] {
        // Worker -> local helper, including plain-text adapter errors.
        let remote = Error::failure(category, "authority rejected the operation").into_io();
        assert_eq!(io_category(&remote), category);
        let remote = io::Error::other(io::Error::other(remote));
        assert_eq!(io_category(&remote), category);
        let local = Error::failure(
            Category::from_status(io_category(&remote).status()),
            "authority denied or unavailable",
        );
        let response = rejection(&local);
        assert_eq!(response.status().as_u16(), category.status());
        assert_eq!(response.headers()["x-capsid-egress-error"], code);
    }
}

#[test]
fn test_missing_authority_socket_is_unavailable_while_a_missing_grant_keeps_its_category() {
    let missing_socket = authority_error(io::Error::from(io::ErrorKind::NotFound).into());
    assert_eq!(
        rejection(&missing_socket).status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let missing_grant = authority_error(Error::failure(Category::NotFound, "grant not found"));
    assert_eq!(missing_grant.category(), Category::NotFound);
}

#[tokio::test]
async fn test_a_failed_connection_is_reported_while_a_panicked_handler_ends_the_gateway()
-> testing::Result {
    let errors = ErrorLog::new("egress connection failed");
    let mut tasks = JoinSet::new();
    tasks.spawn(async { Err(Error::internal("guest HTTP connection ended")) });
    tasks.spawn(async { Ok(()) });
    while let Some(joined) = tasks.join_next().await {
        report_connection(joined, &errors)?;
    }

    let mut tasks = JoinSet::<Result<()>>::new();
    tasks.spawn(async { panic!("handler bug") });
    let joined = tasks.join_next().await.ok_or("panicked task missing")?;
    assert!(report_connection(joined, &errors).is_err());
    Ok(())
}

#[tokio::test]
async fn test_lost_admission_reply_is_fenced_even_when_the_adapter_reports_unavailable()
-> testing::Result {
    use crate::{
        gateway::Authorized,
        grants::{Reservation, Response},
    };

    struct LostReply(Mutex<Option<Reservation>>);

    impl Authority for LostReply {
        fn request(&self, action: Action) -> impl Future<Output = Result<Authorized>> + Send {
            future::ready(self.respond(action))
        }
    }

    impl LostReply {
        fn respond(&self, action: Action) -> Result<Authorized> {
            let mut stored = lock(&self.0);
            match action {
                Action::Reserve { id, target } => {
                    *stored = Some(Reservation {
                        id,
                        target,
                        grant: EgressGrantId::new(),
                        bytes: 0,
                        state: OperationState::Admitted,
                        expires_at: UnixMillis::from_ms(31_000),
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
                            answered_at: UnixMillis::from_ms(1000),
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
            SocketAddrV4::new(Ipv4Addr::new(1, 1, 1, 1), 53),
            Vec::new(),
            Default::default(),
        )?,
        brokers: Default::default(),
        tls: None,
        proxy: network::PROXY_ADDRESS.to_owned(),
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
    let (server, client) = time::timeout(Duration::from_secs(2), async {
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
