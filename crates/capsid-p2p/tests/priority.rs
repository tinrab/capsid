mod testing;

use std::{collections::BTreeSet, error, fs, io, time::Duration};

use capsid_p2p::{
    Config, Error, Identity, Limits, LocalReply, LocalRequest, LocalServer, Management, Peer,
    PeerId, Runtime, connect_control, connect_local, receive_local,
};
use tokio::{io::AsyncWriteExt as _, time};
use tokio_util::sync::CancellationToken;

use crate::testing::{Result, listening};

fn permission(id: PeerId) -> Peer {
    Peer {
        protocols: BTreeSet::from(["echo-v1".into(), "data-v1".into(), "control-v1".into()]),
        ..testing::peer(id, vec![])
    }
}

fn config(peers: Vec<Peer>) -> Config {
    Config {
        management: Some(Management {
            domain: "priority-tests".into(),
            protocols: BTreeSet::from(["data-v1".into(), "control-v1".into()]),
            priority_protocols: BTreeSet::from(["control-v1".into()]),
        }),
        limits: Limits {
            streams: 1,
            management_streams: 4,
            management_reserved: 2,
            commands: 2,
            operation_timeout_ms: 5_000,
            ..Limits::default()
        },
        ..testing::config("priority-tests", peers)
    }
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
        Err(Error::Overloaded)
    ));
    assert!(matches!(
        a.handle().open(b_id, "echo-v1").await,
        Err(Error::Overloaded)
    ));
    assert_eq!(
        a.handle()
            .status()
            .failures
            .get(&capsid_p2p::FailureKind::Capacity),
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
        Ok::<_, Box<dyn error::Error>>(())
    };
    let (served, requested) = time::timeout(Duration::from_secs(2), async {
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
    let server = LocalServer::bind(a.handle(), &directory)?;
    let stop = CancellationToken::new();
    let running = tokio::spawn(server.run(stop.clone()));
    let mut subscribers = Vec::new();
    for _ in 0..2 {
        let mut stream = connect_local(
            &directory,
            &LocalRequest::Subscribe {
                topic: "objects".into(),
            },
        )
        .await?;
        let reply: LocalReply = receive_local(&mut stream).await?;
        assert!(matches!(reply, LocalReply::Subscribed { .. }));
        subscribers.push(stream);
    }
    let mut inspection = connect_local(&directory, &LocalRequest::Inspect).await?;
    let reply: LocalReply = receive_local(&mut inspection).await?;
    assert!(matches!(reply, LocalReply::Inspected(_)));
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
        let mut stream = connect_control(
            &directory,
            &LocalRequest::Request {
                peer: b_id,
                protocol: "control-v1".into(),
                bytes: b"still-live".to_vec(),
            },
        )
        .await?;
        let reply: LocalReply = receive_local(&mut stream).await?;
        assert!(matches!(reply, LocalReply::Response { bytes } if bytes == b"yes"));
        Ok::<_, Box<dyn error::Error>>(())
    };
    let (served, requested) = time::timeout(Duration::from_secs(2), async {
        tokio::join!(serving, requesting)
    })
    .await?;
    served?;
    requested?;
    let mut denied = connect_control(
        &directory,
        &LocalRequest::Subscribe {
            topic: "objects".into(),
        },
    )
    .await?;
    assert!(matches!(
        receive_local::<LocalReply>(&mut denied).await?,
        LocalReply::Error { .. }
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
async fn test_application_connections_leave_room_for_a_new_control_peer() -> Result {
    let root = tempfile::tempdir()?;
    let a = Identity::create(&root.path().join("control"))?;
    let b = Identity::create(&root.path().join("server"))?;
    let b_id = b.peer_id();
    let applications = ["c", "d", "e"]
        .into_iter()
        .map(|name| Identity::create(&root.path().join(name)))
        .collect::<capsid_p2p::Result<Vec<_>>>()?;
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
        settings.limits.operation_timeout_ms = 1_000;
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
        Ok::<_, Box<dyn error::Error>>(())
    };
    let (served, requested) = time::timeout(Duration::from_secs(2), async {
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
async fn test_local_shutdown_reports_replaced_socket_without_deleting_its_replacement() -> Result {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("peer");
    let runtime = Runtime::start(Identity::create(&directory)?, config(vec![]), None)?;
    let server = LocalServer::bind(runtime.handle(), &directory)?;
    fs::remove_file(directory.join("control.sock"))?;
    fs::write(directory.join("control.sock"), b"replacement-owner-data")?;
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let result = server.run(cancellation).await;
    assert!(matches!(result, Err(Error::SocketReplaced)));
    assert!(!directory.join("peer.sock").exists());
    assert_eq!(
        fs::read(directory.join("control.sock"))?,
        b"replacement-owner-data"
    );
    runtime.shutdown().await?;
    Ok(())
}
