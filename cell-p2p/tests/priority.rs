//! Protected protocol admission over actual TCP/Noise/Yamux and private sockets.

use std::collections::BTreeSet;
use std::io;
use std::time::Duration;

use cell_p2p::{Config, Identity, Limits, Management, Multiaddr, Peer, PeerId, Runtime, local};
use libp2p::multiaddr::Protocol;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio_util::sync::CancellationToken;

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

fn permission(id: PeerId) -> Peer {
    Peer {
        id,
        addresses: vec![],
        protocols: BTreeSet::from(["echo-v1".into(), "data-v1".into(), "control-v1".into()]),
        gossip: false,
    }
}

fn config(peers: Vec<Peer>) -> Config {
    Config {
        network: "priority-tests".into(),
        listen: vec![
            Multiaddr::empty()
                .with(Protocol::Ip4(std::net::Ipv4Addr::LOCALHOST))
                .with(Protocol::Tcp(0)),
        ],
        advertise: vec![],
        peers,
        protocols: BTreeSet::from(["echo-v1".into()]),
        management: Some(Management {
            domain: "priority-tests".into(),
            protocols: BTreeSet::from(["data-v1".into(), "control-v1".into()]),
            priority_protocols: BTreeSet::from(["control-v1".into()]),
        }),
        topics: BTreeSet::from(["objects".into()]),
        relays: vec![],
        relay_server: None,
        limits: Limits {
            streams: 1,
            management_streams: 4,
            management_reserved: 2,
            commands: 2,
            operation_seconds: 5,
            ..Limits::default()
        },
    }
}

async fn listening(
    runtime: &Runtime,
) -> std::result::Result<Multiaddr, Box<dyn std::error::Error>> {
    Ok(tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = runtime.handle().status();
            if let Some(address) = status.listen.first() {
                break address.clone().with(Protocol::P2p(status.peer));
            }
            tokio::task::yield_now().await;
        }
    })
    .await?)
}

#[tokio::test]
async fn test_control_survives_full_outgoing_bulk_and_application_stream_pools() -> Result {
    let root = tempfile::tempdir()?;
    let a = Identity::create(&root.path().join("a"))?;
    let b = Identity::create(&root.path().join("b"))?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let mut b = Runtime::start(b, config(vec![permission(a_id)]), None)?;
    let mut peer = permission(b_id);
    peer.addresses.push(listening(&b).await?);
    let a = Runtime::start(a, config(vec![peer]), None)?;
    let mut incoming = b.take_incoming()?;
    let mut held = Vec::new();
    let mut remote = Vec::new();
    for protocol in ["data-v1", "data-v1", "echo-v1"] {
        held.push(a.handle().open(b_id, protocol).await?);
        remote.push(incoming.recv().await.ok_or("missing held stream")?);
    }
    assert!(matches!(
        a.handle().open(b_id, "data-v1").await,
        Err(cell_p2p::Error::Overloaded)
    ));
    assert!(matches!(
        a.handle().open(b_id, "echo-v1").await,
        Err(cell_p2p::Error::Overloaded)
    ));
    assert_eq!(
        a.handle()
            .status()
            .failures
            .get(&cell_p2p::FailureKind::Capacity),
        Some(&2)
    );
    let serving = async {
        let mut control = incoming
            .recv()
            .await
            .ok_or_else(|| io::Error::other("missing control stream"))?;
        assert_eq!(control.protocol, "control-v1");
        assert_eq!(control.stream.read_frame().await?, b"heartbeat");
        control.stream.write_frame(b"accepted").await?;
        control.stream.shutdown().await
    };
    let requesting = async {
        assert_eq!(
            a.handle().request(b_id, "control-v1", b"heartbeat").await?,
            b"accepted"
        );
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (served, requested) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(serving, requesting)
    })
    .await?;
    served?;
    requested?;
    drop((held, remote, incoming));
    a.shutdown().await?;
    b.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_private_control_and_inspection_survive_full_application_subscribers() -> Result {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("a");
    let a = Identity::create(&directory)?;
    let b = Identity::create(&root.path().join("b"))?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let mut b = Runtime::start(b, config(vec![permission(a_id)]), None)?;
    let mut peer = permission(b_id);
    peer.addresses.push(listening(&b).await?);
    let a = Runtime::start(a, config(vec![peer]), None)?;
    let server = local::Server::bind(a.handle(), &directory, local::Objects::default())?;
    let stop = CancellationToken::new();
    let running = tokio::spawn(server.run(stop.clone()));
    let mut subscribers = Vec::new();
    for _ in 0..2 {
        let mut stream = local::connect(
            &directory,
            &local::Request::Subscribe {
                topic: "objects".into(),
            },
        )
        .await?;
        let reply: local::Reply = local::receive(&mut stream).await?;
        assert!(matches!(reply, local::Reply::Ok { .. }));
        subscribers.push(stream);
    }
    let mut inspection = local::connect(&directory, &local::Request::Inspect).await?;
    let reply: local::Reply = local::receive(&mut inspection).await?;
    assert!(matches!(reply, local::Reply::Ok { .. }));
    let mut incoming = b.take_incoming()?;
    let serving = async {
        let mut control = incoming
            .recv()
            .await
            .ok_or_else(|| io::Error::other("missing control stream"))?;
        assert_eq!(control.stream.read_frame().await?, b"still-live");
        control.stream.write_frame(b"yes").await?;
        control.stream.shutdown().await
    };
    let requesting = async {
        let mut stream = local::connect_priority(
            &directory,
            &local::Request::Request {
                peer: b_id,
                protocol: "control-v1".into(),
                bytes: b"still-live".to_vec(),
            },
        )
        .await?;
        let reply: local::Reply = local::receive(&mut stream).await?;
        assert!(
            matches!(reply, local::Reply::Ok { value } if value == serde_json::json!({"bytes":b"yes".as_slice()}))
        );
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (served, requested) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(serving, requesting)
    })
    .await?;
    served?;
    requested?;
    let mut denied = local::connect_priority(
        &directory,
        &local::Request::Subscribe {
            topic: "objects".into(),
        },
    )
    .await?;
    assert!(matches!(
        local::receive::<local::Reply>(&mut denied).await?,
        local::Reply::Error { .. }
    ));
    drop(subscribers);
    stop.cancel();
    running.await??;
    assert!(!directory.join("peer.sock").exists());
    assert!(!directory.join("control.sock").exists());
    a.shutdown().await?;
    b.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_closed_local_subscribers_release_capacity_without_another_message() -> Result {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("a");
    let identity = Identity::create(&directory)?;
    let mut settings = config(vec![]);
    settings.limits.operation_seconds = 30;
    let runtime = Runtime::start(identity, settings, None)?;
    let server = local::Server::bind(runtime.handle(), &directory, local::Objects::default())?;
    let stop = CancellationToken::new();
    let serving = tokio::spawn(server.run(stop.clone()));
    let mut subscribers = Vec::new();
    for _ in 0..2 {
        let mut stream = local::connect(
            &directory,
            &local::Request::Subscribe {
                topic: "objects".into(),
            },
        )
        .await?;
        assert!(matches!(
            local::receive::<local::Reply>(&mut stream).await?,
            local::Reply::Ok { .. }
        ));
        subscribers.push(stream);
    }
    drop(subscribers);
    let admitted = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let mut stream = local::connect(
                &directory,
                &local::Request::Fetch {
                    peer: runtime.handle().status().peer,
                    digest: "invalid".into(),
                },
            )
            .await?;
            if let Ok(local::Reply::Error { message, .. }) = local::receive(&mut stream).await {
                assert_eq!(message, "peer protocol failure: invalid object digest");
                break Ok::<_, cell_p2p::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    stop.cancel();
    serving.await??;
    runtime.shutdown().await?;
    admitted??;
    Ok(())
}

#[tokio::test]
async fn test_closed_local_request_cancels_an_unanswered_peer_stream() -> Result {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("a");
    let a = Identity::create(&directory)?;
    let b = Identity::create(&root.path().join("b"))?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let mut settings = config(vec![permission(a_id)]);
    settings.limits.operation_seconds = 30;
    let mut b = Runtime::start(b, settings, None)?;
    let mut remote = permission(b_id);
    remote.addresses.push(listening(&b).await?);
    let mut settings = config(vec![remote]);
    settings.limits.operation_seconds = 30;
    let a = Runtime::start(a, settings, None)?;
    let server = local::Server::bind(a.handle(), &directory, local::Objects::default())?;
    let stop = CancellationToken::new();
    let serving = tokio::spawn(server.run(stop.clone()));
    let mut incoming = b.take_incoming()?;
    let client = local::connect(
        &directory,
        &local::Request::Request {
            peer: b_id,
            protocol: "echo-v1".into(),
            bytes: b"wait-for-response".to_vec(),
        },
    )
    .await?;
    let mut request = tokio::time::timeout(Duration::from_secs(5), incoming.recv())
        .await?
        .ok_or("missing remote request")?
        .stream;
    assert_eq!(request.read_frame().await?, b"wait-for-response");
    assert_eq!(a.handle().active_streams(), 1);
    drop(client);
    let released = tokio::time::timeout(Duration::from_secs(2), async {
        while a.handle().active_streams() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    stop.cancel();
    serving.await??;
    drop(request);
    a.shutdown().await?;
    b.shutdown().await?;
    released?;
    Ok(())
}

#[tokio::test]
async fn test_local_request_write_half_close_preserves_the_response() -> Result {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("a");
    let a = Identity::create(&directory)?;
    let b = Identity::create(&root.path().join("b"))?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let mut b = Runtime::start(b, config(vec![permission(a_id)]), None)?;
    let mut remote = permission(b_id);
    remote.addresses.push(listening(&b).await?);
    let a = Runtime::start(a, config(vec![remote]), None)?;
    let server = local::Server::bind(a.handle(), &directory, local::Objects::default())?;
    let stop = CancellationToken::new();
    let serving = tokio::spawn(server.run(stop.clone()));
    let mut incoming = b.take_incoming()?;
    let mut client = local::connect(
        &directory,
        &local::Request::Request {
            peer: b_id,
            protocol: "echo-v1".into(),
            bytes: b"half-close".to_vec(),
        },
    )
    .await?;
    client.shutdown().await?;
    let mut request = tokio::time::timeout(Duration::from_secs(5), incoming.recv())
        .await?
        .ok_or("missing remote request")?
        .stream;
    assert_eq!(request.read_frame().await?, b"half-close");
    // Keep the response pending across several cancellation checks.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(a.handle().active_streams(), 1);
    request.write_frame(b"response\0\xff").await?;
    request.shutdown().await?;
    let reply = tokio::time::timeout(
        Duration::from_secs(2),
        local::receive::<local::Reply>(&mut client),
    )
    .await??;
    assert!(
        matches!(reply, local::Reply::Ok { value } if value == serde_json::json!({"bytes":b"response\0\xff".as_slice()}))
    );
    drop(request);
    stop.cancel();
    serving.await??;
    a.shutdown().await?;
    b.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_bulk_rate_limit_does_not_delay_control_requests() -> Result {
    let root = tempfile::tempdir()?;
    let a = Identity::create(&root.path().join("a"))?;
    let b = Identity::create(&root.path().join("b"))?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let mut b = Runtime::start(b, config(vec![permission(a_id)]), None)?;
    let mut peer = permission(b_id);
    peer.addresses.push(listening(&b).await?);
    let mut settings = config(vec![peer]);
    settings.limits.bulk_bytes_per_second = 8 * 1024;
    settings.limits.operation_seconds = 1;
    let a = Runtime::start(a, settings, None)?;
    let mut incoming = b.take_incoming()?;
    let mut data = a.handle().open(b_id, "data-v1").await?;
    let mut receiver = incoming.recv().await.ok_or("missing bulk stream")?.stream;
    let (started, ready) = tokio::sync::oneshot::channel();
    let sending = async {
        data.write_all(&[1; 64]).await?;
        started
            .send(())
            .map_err(|_| io::Error::other("control receiver closed"))?;
        let result = data.write_all(&vec![2; 128 * 1024]).await;
        assert_eq!(
            result.err().map(|error| error.kind()),
            Some(io::ErrorKind::TimedOut)
        );
        drop(data);
        Ok::<_, io::Error>(())
    };
    let receiving = async {
        let mut bytes = Vec::new();
        // Reset after the writer's deadline is an expected incomplete transfer.
        let _ = receiver.read_to_end(&mut bytes).await;
        assert!(bytes.len() < 16 * 1024);
        Ok::<_, io::Error>(())
    };
    let control = async {
        ready.await?;
        let serving = async {
            let mut request = incoming
                .recv()
                .await
                .ok_or_else(|| io::Error::other("missing control request"))?
                .stream;
            assert_eq!(request.read_frame().await?, b"control");
            request.write_frame(b"yes").await?;
            request.shutdown().await
        };
        let requesting = async {
            assert_eq!(
                a.handle().request(b_id, "control-v1", b"control").await?,
                b"yes"
            );
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        let (served, requested) = tokio::time::timeout(Duration::from_millis(750), async {
            tokio::join!(serving, requesting)
        })
        .await?;
        served?;
        requested?;
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (sent, received, controlled) = tokio::time::timeout(Duration::from_secs(4), async {
        tokio::join!(sending, receiving, control)
    })
    .await?;
    sent?;
    received?;
    controlled?;
    a.shutdown().await?;
    b.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_control_waiters_are_bounded_and_cancellation_releases_capacity() -> Result {
    let root = tempfile::tempdir()?;
    let a = Identity::create(&root.path().join("a"))?;
    let b = Identity::create(&root.path().join("b"))?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let mut b = Runtime::start(b, config(vec![permission(a_id)]), None)?;
    let mut peer = permission(b_id);
    peer.addresses.push(listening(&b).await?);
    let a = Runtime::start(a, config(vec![peer]), None)?;
    let mut incoming = b.take_incoming()?;
    let mut held = Vec::new();
    let mut remote = Vec::new();
    for protocol in ["data-v1", "data-v1", "control-v1", "control-v1"] {
        held.push(a.handle().open(b_id, protocol).await?);
        remote.push(incoming.recv().await.ok_or("missing held stream")?);
    }
    let mut waiters = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let handle = a.handle();
        waiters.spawn(async move { handle.open(b_id, "control-v1").await });
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        while a.handle().waiting_control_opens() != 4 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert!(matches!(
        a.handle().open(b_id, "control-v1").await,
        Err(cell_p2p::Error::Overloaded)
    ));
    waiters.abort_all();
    while let Some(result) = waiters.join_next().await {
        assert!(result.is_err_and(|error| error.is_cancelled()));
    }
    assert_eq!(a.handle().waiting_control_opens(), 0);
    drop((held, remote));
    let next = a.handle().open(b_id, "control-v1").await?;
    let accepted = incoming
        .recv()
        .await
        .ok_or("missing replacement control stream")?;
    drop((next, accepted, incoming));
    assert_eq!(a.handle().active_streams(), 0);
    a.shutdown().await?;
    b.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_application_connections_leave_room_for_a_new_control_peer() -> Result {
    let root = tempfile::tempdir()?;
    let a = Identity::create(&root.path().join("control"))?;
    let b = Identity::create(&root.path().join("server"))?;
    let b_id = b.peer_id();
    let applications = ["c", "d", "e"]
        .into_iter()
        .map(|name| Identity::create(&root.path().join(name)))
        .collect::<io::Result<Vec<_>>>()?;
    let mut peers = vec![permission(a.peer_id())];
    peers.extend(applications.iter().map(|identity| Peer {
        id: identity.peer_id(),
        addresses: vec![],
        protocols: BTreeSet::from(["echo-v1".into()]),
        gossip: false,
    }));
    let mut settings = config(peers);
    settings.limits.connections = 4;
    settings.limits.streams = 2;
    let mut b = Runtime::start(b, settings, None)?;
    let address = listening(&b).await?;
    let mut incoming = b.take_incoming()?;
    let mut clients = Vec::new();
    for identity in applications {
        let mut settings = config(vec![Peer {
            id: b_id,
            addresses: vec![address.clone()],
            protocols: BTreeSet::from(["echo-v1".into()]),
            gossip: false,
        }]);
        settings.management = None;
        settings.topics.clear();
        settings.limits.operation_seconds = 1;
        clients.push(Runtime::start(identity, settings, None)?);
    }
    let mut held = Vec::new();
    for client in &clients[..2] {
        held.push(client.handle().open(b_id, "echo-v1").await?);
        held.push(
            incoming
                .recv()
                .await
                .ok_or("missing application stream")?
                .stream,
        );
    }
    assert_eq!(b.handle().status().connections.len(), 2);
    assert!(clients[2].handle().open(b_id, "echo-v1").await.is_err());
    let mut peer = permission(b_id);
    peer.addresses.push(address);
    let a = Runtime::start(a, config(vec![peer]), None)?;
    let serving = async {
        let mut control = incoming
            .recv()
            .await
            .ok_or_else(|| io::Error::other("missing cold control connection"))?
            .stream;
        assert_eq!(control.read_frame().await?, b"new-controller");
        control.write_frame(b"accepted").await?;
        control.shutdown().await
    };
    let requesting = async {
        assert_eq!(
            a.handle()
                .request(b_id, "control-v1", b"new-controller")
                .await?,
            b"accepted"
        );
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (served, requested) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(serving, requesting)
    })
    .await?;
    served?;
    requested?;
    assert!(
        b.handle()
            .status()
            .connections
            .iter()
            .any(|connection| connection.peer == a.handle().status().peer)
    );
    drop(held);
    for client in clients {
        client.shutdown().await?;
    }
    a.shutdown().await?;
    b.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_split_bulk_readers_and_writers_keep_independent_wakeups() -> Result {
    let root = tempfile::tempdir()?;
    let a = Identity::create(&root.path().join("a"))?;
    let b = Identity::create(&root.path().join("b"))?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let mut settings = config(vec![permission(a_id)]);
    settings.limits.bulk_bytes_per_second = 100;
    let mut b = Runtime::start(b, settings, None)?;
    let mut peer = permission(b_id);
    peer.addresses.push(listening(&b).await?);
    let mut settings = config(vec![peer]);
    settings.limits.bulk_bytes_per_second = 100;
    let a = Runtime::start(a, settings, None)?;
    let left = a.handle().open(b_id, "echo-v1").await?;
    let mut incoming = b.take_incoming()?;
    let right = incoming
        .recv()
        .await
        .ok_or("missing full duplex stream")?
        .stream;
    let (mut left_read, mut left_write) = tokio::io::split(left);
    let (mut right_read, mut right_write) = tokio::io::split(right);
    let mut work = tokio::task::JoinSet::new();
    work.spawn(async move {
        let mut bytes = Vec::new();
        left_read.read_to_end(&mut bytes).await?;
        assert_eq!(bytes, b"right-to-left\0\xff");
        Ok::<_, io::Error>(())
    });
    work.spawn(async move {
        let mut bytes = Vec::new();
        right_read.read_to_end(&mut bytes).await?;
        assert_eq!(bytes, b"left-to-right\xff\0");
        Ok::<_, io::Error>(())
    });
    work.spawn(async move {
        left_write.write_all(b"left-to-right\xff\0").await?;
        left_write.shutdown().await
    });
    work.spawn(async move {
        right_write.write_all(b"right-to-left\0\xff").await?;
        right_write.shutdown().await
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(result) = work.join_next().await {
            result??;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    assert_eq!(a.handle().active_streams(), 0);
    assert_eq!(b.handle().active_streams(), 0);
    a.shutdown().await?;
    b.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_full_gossip_validation_pool_leaves_control_requests_usable() -> Result {
    use std::sync::Arc;
    let root = tempfile::tempdir()?;
    let a = Identity::create(&root.path().join("a"))?;
    let b = Identity::create(&root.path().join("b"))?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let validator: cell_p2p::Validator = {
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        Arc::new(move |_| {
            let release = Arc::clone(&release);
            entered.notify_one();
            Box::pin(async move { release.acquire().await.is_ok() })
        })
    };
    let mut peer = permission(a_id);
    peer.gossip = true;
    let mut settings = config(vec![peer]);
    settings.limits.validations = 1;
    settings.limits.gossip_per_second = 64;
    let mut b = Runtime::start(b, settings, Some(validator))?;
    let mut peer = permission(b_id);
    peer.addresses.push(listening(&b).await?);
    peer.gossip = true;
    let mut settings = config(vec![peer]);
    settings.limits.gossip_per_second = 64;
    let a = Runtime::start(a, settings, None)?;
    let mut events = b.handle().events();
    a.handle().subscribe("objects", true).await?;
    b.handle().subscribe("objects", true).await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while a
            .handle()
            .publish("objects", b"held-validation".to_vec())
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        entered.notified().await;
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    a.handle()
        .publish("objects", b"overloaded-validation".to_vec())
        .await?;
    tokio::time::timeout(Duration::from_secs(1), async {
        while b
            .handle()
            .status()
            .failures
            .get(&cell_p2p::FailureKind::Validation)
            .copied()
            .unwrap_or_default()
            == 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let mut incoming = b.take_incoming()?;
    let serving = async {
        let mut control = incoming
            .recv()
            .await
            .ok_or_else(|| io::Error::other("missing control while validation is full"))?
            .stream;
        assert_eq!(control.read_frame().await?, b"heartbeat");
        control.write_frame(b"accepted").await?;
        control.shutdown().await
    };
    let requesting = async {
        assert_eq!(
            a.handle().request(b_id, "control-v1", b"heartbeat").await?,
            b"accepted"
        );
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (served, requested) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(serving, requesting)
    })
    .await?;
    served?;
    requested?;
    release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if let cell_p2p::Event::Gossip(message) = events.recv().await? {
                assert_eq!(message.data, b"held-validation");
                break Ok::<_, Box<dyn std::error::Error>>(());
            }
        }
    })
    .await??;
    a.shutdown().await?;
    b.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_local_shutdown_reports_replaced_socket_without_deleting_its_replacement() -> Result {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("peer");
    let runtime = Runtime::start(Identity::create(&directory)?, config(vec![]), None)?;
    let server = local::Server::bind(runtime.handle(), &directory, local::Objects::default())?;
    std::fs::remove_file(directory.join("control.sock"))?;
    std::fs::write(directory.join("control.sock"), b"replacement-owner-data")?;
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let result = server.run(cancellation).await;
    assert!(
        matches!(result, Err(cell_p2p::Error::Io(error)) if error.kind() == io::ErrorKind::AlreadyExists)
    );
    assert!(!directory.join("peer.sock").exists());
    assert_eq!(
        std::fs::read(directory.join("control.sock"))?,
        b"replacement-owner-data"
    );
    runtime.shutdown().await?;
    Ok(())
}
