//! Real loopback TCP/Noise/Yamux operations, without a controller or KVM.

use std::collections::BTreeSet;
use std::io;
use std::net::Ipv4Addr;
use std::time::Duration;

use cell_p2p::{Config, Identity, Limits, Multiaddr, Peer, PeerId, Runtime};
use libp2p::multiaddr::Protocol;
use tokio::io::AsyncWriteExt;

fn config(network: &str, peers: Vec<Peer>) -> Config {
    Config {
        network: network.into(),
        listen: vec![
            Multiaddr::empty()
                .with(Protocol::Ip4(Ipv4Addr::LOCALHOST))
                .with(Protocol::Tcp(0)),
        ],
        advertise: vec![],
        peers,
        protocols: BTreeSet::from(["echo-v1".into()]),
        management: None,
        topics: BTreeSet::from(["objects".into()]),
        relays: vec![],
        relay_server: None,
        limits: Limits {
            operation_seconds: 5,
            ..Limits::default()
        },
    }
}

fn peer(id: PeerId, addresses: Vec<Multiaddr>) -> Peer {
    Peer {
        id,
        addresses,
        protocols: BTreeSet::from(["echo-v1".into()]),
        gossip: true,
    }
}

async fn listening(runtime: &Runtime) -> io::Result<Multiaddr> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(address) = runtime.handle().status().listen.first() {
                return address
                    .clone()
                    .with_p2p(runtime.handle().status().peer)
                    .map_err(|_| io::Error::other("address has conflicting PeerId"));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(io::Error::other)?
}

#[tokio::test]
async fn test_standalone_runtime_failure_closes_its_private_api()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempfile::tempdir()?;
    let directory = temporary.path().join("peer");
    let identity = Identity::create(&directory)?;
    let runtime = Runtime::start(identity, config("test", vec![]), None)?;
    let handle = runtime.handle();
    let serving = tokio::spawn({
        let directory = directory.clone();
        async move {
            cell_p2p::local::serve(
                runtime,
                &directory,
                cell_p2p::local::Objects::default(),
                true,
                tokio_util::sync::CancellationToken::new(),
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !directory.join("peer.sock").exists() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    handle.cancel();
    let result = tokio::time::timeout(Duration::from_secs(2), serving).await??;
    assert!(matches!(result, Err(cell_p2p::Error::Closed)));
    assert!(!directory.join("peer.sock").exists());
    assert_eq!(handle.active_streams(), 0);
    Ok(())
}

#[tokio::test]
async fn test_standalone_handler_reuses_single_slot_after_truncated_frames()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempfile::tempdir()?;
    let directory = temporary.path().join("b");
    let a = Identity::create(&temporary.path().join("a"))?;
    let b = Identity::create(&directory)?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let mut profile = config("test", vec![peer(a_id, vec![])]);
    profile.limits.streams = 1;
    let b = Runtime::start(b, profile, None)?;
    let address = listening(&b).await?;
    let observed = b.handle();
    let a = Runtime::start(a, config("test", vec![peer(b_id, vec![address])]), None)?;
    let stop = tokio_util::sync::CancellationToken::new();
    let serving = tokio::spawn({
        let directory = directory.clone();
        let stop = stop.clone();
        async move {
            cell_p2p::local::serve(
                b,
                &directory,
                cell_p2p::local::Objects::default(),
                true,
                stop,
            )
            .await
        }
    });
    for _ in 0..16 {
        let mut broken = a.handle().open(b_id, "echo-v1").await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            while observed.active_streams() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        // Advertise eight payload bytes and close after sending only two.
        broken.write_all(&[0, 0, 0, 8, 0, 255]).await?;
        broken.shutdown().await?;
        drop(broken);
        tokio::time::timeout(Duration::from_secs(5), async {
            while observed.active_streams() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        assert_eq!(
            a.handle().request(b_id, "echo-v1", b"alive\0\xff").await?,
            b"alive\0\xff"
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while observed.active_streams() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
    }
    stop.cancel();
    serving.await??;
    assert!(!directory.join("peer.sock").exists());
    assert_eq!(observed.active_streams(), 0);
    a.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_binary_request_half_close_and_owned_shutdown()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempfile::tempdir()?;
    let a = Identity::create(&temporary.path().join("a"))?;
    let b = Identity::create(&temporary.path().join("b"))?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let mut b = Runtime::start(b, config("test", vec![peer(a_id, vec![])]), None)?;
    let address = listening(&b).await?;
    let a = Runtime::start(a, config("test", vec![peer(b_id, vec![address])]), None)?;
    let mut incoming = b.take_incoming()?;
    let server = tokio::spawn(async move {
        let mut stream = incoming
            .recv()
            .await
            .ok_or_else(|| io::Error::other("missing stream"))?
            .stream;
        let bytes = stream.read_frame().await?;
        let mut tail = [0_u8; 1];
        assert_eq!(
            tokio::io::AsyncReadExt::read(&mut stream, &mut tail).await?,
            0
        );
        stream.write_frame(&bytes).await?;
        // A framed response completes without waiting for peer EOF.
        tokio::time::sleep(Duration::from_millis(100)).await;
        stream.shutdown().await
    });
    let bytes = b"\0binary\xff\nrequest";
    assert_eq!(a.handle().request(b_id, "echo-v1", bytes).await?, bytes);
    server.await??;
    let handle = a.handle();
    assert_eq!(handle.active_streams(), 0);
    a.shutdown().await?;
    assert!(handle.status().stopped);
    assert!(matches!(
        handle.open(b_id, "echo-v1").await,
        Err(cell_p2p::Error::Closed)
    ));
    b.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_network_domain_mismatch_never_reaches_application()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempfile::tempdir()?;
    let a = Identity::create(&temporary.path().join("a"))?;
    let b = Identity::create(&temporary.path().join("b"))?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let mut b = Runtime::start(b, config("other", vec![peer(a_id, vec![])]), None)?;
    let address = listening(&b).await?;
    let a = Runtime::start(a, config("test", vec![peer(b_id, vec![address])]), None)?;
    let mut incoming = b.take_incoming()?;
    assert!(matches!(
        a.handle().request(b_id, "echo-v1", b"forbidden").await,
        Err(cell_p2p::Error::Unsupported)
    ));
    assert!(
        a.handle()
            .status()
            .connections
            .iter()
            .all(|connection| !connection.network_verified)
    );
    assert!(
        b.handle()
            .status()
            .connections
            .iter()
            .all(|connection| !connection.network_verified)
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), incoming.recv())
            .await
            .is_err()
    );
    a.shutdown().await?;
    b.shutdown().await?;
    Ok(())
}

#[test]
fn test_configuration_rejects_unbounded_or_unsupported_transport() {
    let mut config = config("test", vec![]);
    config.limits.streams = 0;
    assert!(config.validate().is_err());
    config.limits = Limits::default();
    config.listen = vec![
        Multiaddr::empty()
            .with(Protocol::Ip4(Ipv4Addr::LOCALHOST))
            .with(Protocol::Udp(7))
            .with(Protocol::QuicV1),
    ];
    assert!(config.validate().is_err());
}

#[test]
fn test_memory_reservation_tracks_buffers_and_queues_without_reserving_transfer_bytes()
-> Result<(), Box<dyn std::error::Error>> {
    let original = config("memory", vec![]);
    let reserved = original.memory_reservation()?;
    assert!(reserved.validate(reserved.memory_mib));
    assert!(!reserved.validate(reserved.memory_mib - 1));
    let mut larger = original.clone();
    larger.limits.connections += 1;
    assert!(larger.memory_reservation()?.memory_mib > reserved.memory_mib);
    larger = original.clone();
    larger.limits.commands += 1;
    assert!(larger.memory_reservation()?.memory_mib > reserved.memory_mib);
    larger = original.clone();
    larger.limits.streams += 1;
    assert!(larger.memory_reservation()?.memory_mib > reserved.memory_mib);
    larger = original.clone();
    larger.limits.stream_bytes *= 2;
    assert_eq!(larger.memory_reservation()?, reserved);
    larger = original.clone();
    larger.peers.push(peer(PeerId::random(), vec![]));
    assert!(larger.memory_reservation()?.memory_mib > reserved.memory_mib);
    larger.topics.clear();
    assert!(larger.memory_reservation()?.memory_mib < reserved.memory_mib);
    larger.limits.connections = u32::MAX;
    assert!(larger.memory_reservation().is_err());
    Ok(())
}

#[tokio::test]
async fn test_bounded_muxer_interoperates_with_upstream_yamux_over_noise_tcp()
-> Result<(), Box<dyn std::error::Error>> {
    use futures_util::StreamExt as _;
    use libp2p::{SwarmBuilder, noise, ping, swarm::SwarmEvent, tcp, yamux};
    let temporary = tempfile::tempdir()?;
    let cell = Identity::create(&temporary.path().join("cell"))?;
    let cell_id = cell.peer_id();
    let mut upstream = SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_behaviour(|_| ping::Behaviour::default())?
        .build();
    let upstream_id = *upstream.local_peer_id();
    upstream.listen_on("/ip4/127.0.0.1/tcp/0".parse()?)?;
    let address = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let SwarmEvent::NewListenAddr { address, .. } = upstream.select_next_some().await {
                break address;
            }
        }
    })
    .await?;
    let config = config(
        "interop",
        vec![peer(
            upstream_id,
            vec![address.with(Protocol::P2p(upstream_id))],
        )],
    );
    let reservation = config.memory_reservation()?;
    let cell = Runtime::start(cell, config, None)?;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let SwarmEvent::Behaviour(event) = upstream.select_next_some().await
                && event.peer == cell_id
                && event.result.is_ok()
            {
                break;
            }
        }
    })
    .await?;
    let status = cell.handle().status();
    assert!(
        status
            .connections
            .iter()
            .any(|connection| connection.peer == upstream_id && !connection.network_verified)
    );
    assert_eq!(status.memory_reservation, reservation);
    cell.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_explicit_relay_carries_binary_stream_without_direct_peer_address()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempfile::tempdir()?;
    let a = Identity::create(&temporary.path().join("a"))?;
    let b = Identity::create(&temporary.path().join("b"))?;
    let relay = Identity::create(&temporary.path().join("relay"))?;
    let (a_id, b_id, relay_id) = (a.peer_id(), b.peer_id(), relay.peer_id());
    let reservation = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let address = Multiaddr::empty()
        .with(Protocol::Ip4(Ipv4Addr::LOCALHOST))
        .with(Protocol::Tcp(reservation.local_addr()?.port()));
    drop(reservation);
    let mut relay_config = config("test", vec![peer(a_id, vec![]), peer(b_id, vec![])]);
    relay_config.listen = vec![address.clone()];
    relay_config.advertise = vec![address.clone()];
    relay_config.relay_server = Some(cell_p2p::RelayLimits {
        reservation_seconds: 10,
        ..cell_p2p::RelayLimits::default()
    });
    let relay = Runtime::start(relay, relay_config, None)?;
    let address = address.with(Protocol::P2p(relay_id));
    let mut b_config = config(
        "test",
        vec![peer(a_id, vec![]), peer(relay_id, vec![address.clone()])],
    );
    b_config.relays = vec![address.clone()];
    let mut b = Runtime::start(b, b_config, None)?;
    tokio::time::timeout(Duration::from_secs(10), async {
        while !b.handle().status().reservations.contains(&relay_id) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await?;
    // Open the first circuit after the original reservation expires. Success
    // requires the client to renew rather than rely on an existing circuit.
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert!(b.handle().status().reservations.contains(&relay_id));
    let relayed_address = address
        .clone()
        .with(Protocol::P2pCircuit)
        .with(Protocol::P2p(b_id));
    let a = Runtime::start(
        a,
        config(
            "test",
            vec![
                peer(b_id, vec![relayed_address]),
                peer(relay_id, vec![address]),
            ],
        ),
        None,
    )?;
    let mut incoming = b.take_incoming()?;
    let server = tokio::spawn(async move {
        let mut stream = incoming
            .recv()
            .await
            .ok_or_else(|| io::Error::other("missing relay stream"))?
            .stream;
        let bytes = stream.read_frame().await?;
        stream.write_frame(&bytes).await?;
        stream.shutdown().await
    });
    let bytes = b"\xffthrough relay\0";
    assert_eq!(a.handle().request(b_id, "echo-v1", bytes).await?, bytes);
    assert!(
        a.handle()
            .status()
            .connections
            .iter()
            .any(|connection| connection.peer == b_id && connection.relayed)
    );
    server.await??;
    relay.shutdown().await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while b.handle().status().reservations.contains(&relay_id) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await?;
    a.shutdown().await?;
    b.shutdown().await?;
    Ok(())
}

#[test]
fn test_relay_server_requires_an_advertised_reservation_address()
-> Result<(), Box<dyn std::error::Error>> {
    let mut config = config("test", vec![]);
    config.validate()?;
    config.relay_server = Some(cell_p2p::RelayLimits::default());
    assert!(matches!(
        config.validate(),
        Err(cell_p2p::Error::Configuration(
            "relay server requires an advertised reservation address"
        ))
    ));
    config.advertise = vec!["/ip4/127.0.0.1/tcp/19000".parse()?];
    config.validate()?;
    Ok(())
}

#[tokio::test]
async fn test_validated_gossip_announcement_and_verified_object_fetch()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempfile::tempdir()?;
    let a = Identity::create(&temporary.path().join("a"))?;
    let b = Identity::create(&temporary.path().join("b"))?;
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    let validator: cell_p2p::Validator = std::sync::Arc::new(|message| {
        Box::pin(async move { cell_p2p::local::valid_announcement(&message.data) })
    });
    let object = b"opaque object\0\xff bytes";
    let expected = cell_p2p::local::digest(object);
    let mut b_config = config("test", vec![peer(a_id, vec![])]);
    b_config.protocols.insert("objects-v1".into());
    b_config.peers[0].protocols.insert("objects-v1".into());
    let mut b = Runtime::start(b, b_config, Some(std::sync::Arc::clone(&validator)))?;
    let address = listening(&b).await?;
    let mut a_config = config("test", vec![peer(b_id, vec![address])]);
    a_config.protocols.insert("objects-v1".into());
    a_config.peers[0].protocols.insert("objects-v1".into());
    let a = Runtime::start(a, a_config, Some(validator))?;
    let mut events = a.handle().events();
    a.handle().subscribe("objects", true).await?;
    b.handle().subscribe("objects", true).await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if b.handle()
                .publish("objects", expected.as_bytes().to_vec())
                .await
                .is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await?;
    let message = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let cell_p2p::Event::Gossip(message) =
                events.recv().await.map_err(io::Error::other)?
            {
                break Ok::<_, io::Error>(message);
            }
        }
    })
    .await??;
    assert_eq!(message.source, b_id);
    assert_eq!(message.data, expected.as_bytes());
    b.handle()
        .publish("objects", expected.as_bytes().to_vec())
        .await?;
    let repeated = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let cell_p2p::Event::Gossip(message) =
                events.recv().await.map_err(io::Error::other)?
            {
                break Ok::<_, io::Error>(message);
            }
        }
    })
    .await??;
    assert_eq!(repeated.data, message.data);
    assert_ne!(repeated.id, message.id);
    let object_path = temporary.path().join("object.bin");
    tokio::fs::write(&object_path, object).await?;
    let objects = cell_p2p::local::Objects::load(&[object_path], 1024).await?;
    let mut incoming = b.take_incoming()?;
    let directory = temporary.path().join("a");
    let stop = tokio_util::sync::CancellationToken::new();
    let api =
        cell_p2p::local::Server::bind(a.handle(), &directory, cell_p2p::local::Objects::default())?;
    let api_task = tokio::spawn(api.run(stop.clone()));
    let serving = async {
        let incoming = incoming
            .recv()
            .await
            .ok_or_else(|| io::Error::other("missing object stream"))?;
        assert_eq!(incoming.protocol, "objects-v1");
        cell_p2p::local::serve_example(incoming, objects, false)
            .await
            .map_err(io::Error::other)
    };
    let fetching = async {
        let mut stream = cell_p2p::local::connect(
            &directory,
            &cell_p2p::local::Request::Fetch {
                peer: b_id,
                digest: expected.clone(),
            },
        )
        .await?;
        cell_p2p::local::receive::<cell_p2p::local::Reply>(&mut stream).await
    };
    let (served, reply) = tokio::join!(serving, fetching);
    served?;
    let cell_p2p::local::Reply::Ok { value } = reply? else {
        return Err("valid object fetch failed".into());
    };
    let bytes: Vec<u8> = serde_json::from_value(value["bytes"].clone())?;
    assert_eq!(cell_p2p::local::digest(&bytes), expected);
    let missing = cell_p2p::local::digest(b"missing object");
    let serving = async {
        let incoming = incoming
            .recv()
            .await
            .ok_or_else(|| io::Error::other("missing object stream"))?;
        cell_p2p::local::serve_example(incoming, cell_p2p::local::Objects::default(), false)
            .await
            .map_err(io::Error::other)
    };
    let fetching = async {
        let mut stream = cell_p2p::local::connect(
            &directory,
            &cell_p2p::local::Request::Fetch {
                peer: b_id,
                digest: missing,
            },
        )
        .await?;
        cell_p2p::local::receive::<cell_p2p::local::Reply>(&mut stream).await
    };
    let (served, reply) = tokio::join!(serving, fetching);
    served?;
    assert!(matches!(
        reply?,
        cell_p2p::local::Reply::Error { message, uncertain: false }
            if message == "peer protocol failure: object not found"
    ));
    stop.cancel();
    api_task.await??;
    a.shutdown().await?;
    b.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_dispatched_request_is_uncertain_and_never_replayed_after_reconnect()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempfile::tempdir()?;
    let a = Identity::create(&temporary.path().join("a"))?;
    let b_directory = temporary.path().join("b");
    let b_identity = Identity::create(&b_directory)?;
    let (a_id, b_id) = (a.peer_id(), b_identity.peer_id());
    let mut b = Runtime::start(b_identity, config("test", vec![peer(a_id, vec![])]), None)?;
    let address = listening(&b).await?;
    let a = Runtime::start(
        a,
        config("test", vec![peer(b_id, vec![address.clone()])]),
        None,
    )?;
    let mut incoming = b.take_incoming()?;
    let mutations = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = std::sync::Arc::clone(&mutations);
    let server = tokio::spawn(async move {
        let mut stream = incoming
            .recv()
            .await
            .ok_or_else(|| io::Error::other("missing mutation stream"))?
            .stream;
        assert_eq!(stream.read_frame().await?, b"mutate-once");
        observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // Lose the response after applying a mutation.
        drop(stream);
        Ok::<_, io::Error>(())
    });
    assert!(matches!(
        a.handle().request(b_id, "echo-v1", b"mutate-once").await,
        Err(cell_p2p::Error::Uncertain(_))
    ));
    server.await??;
    b.shutdown().await?;
    assert_eq!(Identity::load(&b_directory)?.peer_id(), b_id);
    let mut restart_config = config("test", vec![peer(a_id, vec![])]);
    let mut listener = address;
    listener.pop();
    restart_config.listen = vec![listener];
    let mut restarted = Runtime::start(Identity::load(&b_directory)?, restart_config, None)?;
    let mut after_restart = restarted.take_incoming()?;
    tokio::time::timeout(Duration::from_secs(10), async {
        while restarted.handle().status().connections.is_empty() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await?;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(matches!(
        after_restart.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(mutations.load(std::sync::atomic::Ordering::SeqCst), 1);
    a.shutdown().await?;
    restarted.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn test_management_stream_reserve_survives_full_application_pool_and_denies_app_only_peer()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempfile::tempdir()?;
    let a_identity = Identity::create(&temporary.path().join("a"))?;
    let b_identity = Identity::create(&temporary.path().join("b"))?;
    let c_identity = Identity::create(&temporary.path().join("c"))?;
    let (a_id, b_id, c_id) = (
        a_identity.peer_id(),
        b_identity.peer_id(),
        c_identity.peer_id(),
    );
    let management = cell_p2p::Management {
        priority_protocols: BTreeSet::new(),
        domain: "cluster-one".into(),
        protocols: BTreeSet::from(["rpc-v1".into()]),
    };
    let mut a_permission = peer(a_id, vec![]);
    a_permission.protocols.insert("rpc-v1".into());
    let mut b_config = config("test", vec![a_permission, peer(c_id, vec![])]);
    b_config.management = Some(management.clone());
    b_config.limits.streams = 1;
    b_config.limits.management_streams = 1;
    let mut b = Runtime::start(b_identity, b_config, None)?;
    let address = listening(&b).await?;
    let mut b_permission = peer(b_id, vec![address.clone()]);
    b_permission.protocols.insert("rpc-v1".into());
    let mut a_config = config("test", vec![b_permission.clone()]);
    a_config.management = Some(management.clone());
    a_config.limits.streams = 1;
    a_config.limits.management_streams = 1;
    let a = Runtime::start(a_identity, a_config, None)?;
    let held_application = a.handle().open(b_id, "echo-v1").await?;
    assert!(matches!(
        a.handle().open(b_id, "echo-v1").await,
        Err(cell_p2p::Error::Overloaded)
    ));
    let mut incoming = b.take_incoming()?;
    let held_incoming = incoming
        .recv()
        .await
        .ok_or_else(|| io::Error::other("missing application stream"))?;
    assert!(!held_incoming.management);
    let server = tokio::spawn(async move {
        let mut control = incoming
            .recv()
            .await
            .ok_or_else(|| io::Error::other("missing management stream"))?;
        assert!(control.management);
        assert_eq!(control.peer, a_id);
        assert_eq!(control.stream.read_frame().await?, b"control");
        control.stream.write_frame(b"authorized").await?;
        control.stream.shutdown().await?;
        Ok::<_, io::Error>(incoming)
    });
    assert_eq!(
        a.handle().request(b_id, "rpc-v1", b"control").await?,
        b"authorized"
    );
    let mut incoming = server.await??;
    let mut c_config = config("test", vec![b_permission]);
    c_config.management = Some(management);
    let c = Runtime::start(c_identity, c_config, None)?;
    // A peer cannot grant itself remote management permission through its own config.
    assert!(
        c.handle()
            .request(b_id, "rpc-v1", b"forbidden")
            .await
            .is_err()
    );
    assert!(matches!(
        incoming.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    drop(held_application);
    drop(held_incoming);
    c.shutdown().await?;
    a.shutdown().await?;
    b.shutdown().await?;
    Ok(())
}

#[test]
fn explicit_ip_addresses_include_advertised_listeners_peers_and_relay_hops()
-> Result<(), Box<dyn std::error::Error>> {
    let remote = Identity::generate().peer_id();
    let relay = Identity::generate().peer_id();
    let mut config = config(
        "addresses",
        vec![
            peer(
                remote,
                vec![
                    format!("/ip4/5.6.7.8/tcp/1234/p2p/{relay}/p2p-circuit/p2p/{remote}")
                        .parse()?,
                ],
            ),
            peer(
                relay,
                vec![format!("/ip4/9.10.11.12/tcp/1234/p2p/{relay}").parse()?],
            ),
        ],
    );
    config.advertise = vec!["/ip6/::ffff:1.2.3.4/tcp/1234".parse()?];
    config.relays = vec![format!("/ip4/9.10.11.12/tcp/1234/p2p/{relay}").parse()?];
    config.validate()?;
    assert_eq!(
        config.ip_addresses(),
        BTreeSet::from([
            std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
            std::net::IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)),
            std::net::IpAddr::V4(Ipv4Addr::new(5, 6, 7, 8)),
            std::net::IpAddr::V4(Ipv4Addr::new(9, 10, 11, 12)),
        ])
    );
    Ok(())
}
