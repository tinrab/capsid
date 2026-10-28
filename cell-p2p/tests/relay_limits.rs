//! Actual relay circuits share a transit budget and expire on wire inactivity.

use std::collections::BTreeSet;
use std::io;
use std::net::{Ipv4Addr, TcpListener};
use std::time::Duration;

use cell_p2p::{Config, Identity, Incoming, Limits, Multiaddr, Peer, PeerId, RelayLimits, Runtime};
use libp2p::multiaddr::Protocol;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn permission(id: PeerId, addresses: Vec<Multiaddr>) -> Peer {
    Peer {
        id,
        addresses,
        protocols: BTreeSet::from(["echo-v1".into()]),
        gossip: false,
    }
}

fn config(peers: Vec<Peer>) -> Config {
    Config {
        network: "relay-budget-tests".into(),
        listen: vec![],
        advertise: vec![],
        peers,
        protocols: BTreeSet::from(["echo-v1".into()]),
        management: None,
        topics: BTreeSet::new(),
        relays: vec![],
        relay_server: None,
        limits: Limits {
            connections: 8,
            streams: 4,
            operation_seconds: 15,
            bulk_bytes_per_second: 1024 * 1024 * 1024,
            ..Limits::default()
        },
    }
}

struct Fixture {
    _directory: tempfile::TempDir,
    relay: Runtime,
    receiver: Runtime,
    clients: Vec<Runtime>,
    incoming: mpsc::Receiver<Incoming>,
    destination: PeerId,
}

impl Fixture {
    async fn start(client_count: usize, limits: RelayLimits) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let receiver = Identity::create(&directory.path().join("receiver"))?;
        let relay = Identity::create(&directory.path().join("relay"))?;
        let destination = receiver.peer_id();
        let relay_id = relay.peer_id();
        let mut clients = Vec::new();
        for index in 0..client_count {
            clients.push(Identity::create(
                &directory.path().join(format!("client-{index}")),
            )?);
        }
        let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let address = Multiaddr::empty()
            .with(Protocol::Ip4(Ipv4Addr::LOCALHOST))
            .with(Protocol::Tcp(port.local_addr()?.port()));
        drop(port);
        let mut peers = vec![permission(destination, vec![])];
        peers.extend(
            clients
                .iter()
                .map(|identity| permission(identity.peer_id(), vec![])),
        );
        let mut settings = config(peers);
        settings.listen.push(address.clone());
        settings.advertise.push(address.clone());
        settings.relay_server = Some(limits);
        let relay = Runtime::start(relay, settings, None)?;
        let address = address.with(Protocol::P2p(relay_id));
        let mut peers = vec![permission(relay_id, vec![address.clone()])];
        peers.extend(
            clients
                .iter()
                .map(|identity| permission(identity.peer_id(), vec![])),
        );
        let mut settings = config(peers);
        settings.relays.push(address.clone());
        let mut receiver = Runtime::start(receiver, settings, None)?;
        tokio::time::timeout(Duration::from_secs(8), async {
            while !receiver.handle().status().reservations.contains(&relay_id) {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let incoming = receiver.take_incoming()?;
        let target = address
            .clone()
            .with(Protocol::P2pCircuit)
            .with(Protocol::P2p(destination));
        let clients = clients
            .into_iter()
            .map(|identity| {
                Runtime::start(
                    identity,
                    config(vec![
                        permission(destination, vec![target.clone()]),
                        permission(relay_id, vec![address.clone()]),
                    ]),
                    None,
                )
            })
            .collect::<cell_p2p::Result<Vec<_>>>()?;
        Ok(Self {
            _directory: directory,
            relay,
            receiver,
            clients,
            incoming,
            destination,
        })
    }

    async fn stop(self) -> Result {
        for client in self.clients {
            client.shutdown().await?;
        }
        self.receiver.shutdown().await?;
        self.relay.shutdown().await?;
        Ok(())
    }
}

#[tokio::test]
async fn test_relay_transit_bandwidth_is_shared_across_independent_circuits() -> Result {
    let mut fixture = Fixture::start(
        2,
        RelayLimits {
            bytes_per_second: 32 * 1024,
            idle_seconds: 10,
            ..RelayLimits::default()
        },
    )
    .await?;
    let mut pairs = Vec::new();
    for client in &fixture.clients {
        let outgoing = client.handle().open(fixture.destination, "echo-v1").await?;
        let incoming = fixture
            .incoming
            .recv()
            .await
            .ok_or("missing relay stream")?;
        assert_eq!(incoming.peer, client.handle().status().peer);
        assert!(
            client
                .handle()
                .status()
                .connections
                .iter()
                .any(|connection| connection.peer == fixture.destination && connection.relayed)
        );
        pairs.push((outgoing, incoming.stream));
    }
    assert_eq!(
        fixture
            .relay
            .handle()
            .status()
            .relay_server
            .ok_or("missing relay status")?
            .active_circuits,
        2
    );
    let started = Instant::now();
    let mut work = JoinSet::new();
    for (index, (mut sending, mut receiving)) in pairs.into_iter().enumerate() {
        let expected = vec![index as u8 + 1; 16 * 1024];
        let bytes = expected.clone();
        work.spawn(async move {
            sending.write_all(&bytes).await?;
            sending.shutdown().await
        });
        work.spawn(async move {
            let mut bytes = Vec::new();
            receiving.read_to_end(&mut bytes).await?;
            assert_eq!(bytes, expected);
            Ok::<_, io::Error>(())
        });
    }
    tokio::time::timeout(Duration::from_secs(8), async {
        while let Some(result) = work.join_next().await {
            result??;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    // Each byte is read on one relay leg and written on the other. A separate
    // allowance per connection would incorrectly let both circuits finish early.
    assert!(started.elapsed() >= Duration::from_millis(1400));
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let status = fixture
                .relay
                .handle()
                .status()
                .relay_server
                .ok_or("missing relay status")?;
            if status.traffic.bytes_read + status.traffic.bytes_written >= 64 * 1024
                && status.traffic.rate_waits > 0
            {
                break Ok::<_, Box<dyn std::error::Error>>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    fixture.stop().await
}

#[tokio::test]
async fn test_idle_relay_circuit_fails_pending_response_and_recovers_new_operations() -> Result {
    let mut fixture = Fixture::start(
        1,
        RelayLimits {
            idle_seconds: 1,
            ..RelayLimits::default()
        },
    )
    .await?;
    let handle = fixture.clients[0].handle();
    let destination = fixture.destination;
    let request =
        tokio::spawn(async move { handle.request(destination, "echo-v1", b"held").await });
    let mut held = fixture
        .incoming
        .recv()
        .await
        .ok_or("missing held circuit")?
        .stream;
    assert_eq!(held.read_frame().await?, b"held");
    let outcome = tokio::time::timeout(Duration::from_secs(4), request).await??;
    assert!(matches!(outcome, Err(cell_p2p::Error::Uncertain(_))));
    drop(held);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let status = fixture
                .relay
                .handle()
                .status()
                .relay_server
                .ok_or("missing relay status")?;
            if status.active_circuits == 0
                && status.traffic.idle_timeouts > 0
                && !status.reservations.is_empty()
            {
                break Ok::<_, Box<dyn std::error::Error>>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    // Retry only opening a byte stream, before any application bytes. There is
    // no replay of the dispatched request whose response was lost above.
    let mut next = tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            match fixture.clients[0]
                .handle()
                .open(destination, "echo-v1")
                .await
            {
                Err(cell_p2p::Error::Closed) => tokio::task::yield_now().await,
                result => break result,
            }
        }
    })
    .await??;
    let mut serving = fixture
        .incoming
        .recv()
        .await
        .ok_or("missing recovered circuit")?
        .stream;
    next.write_frame(b"new operation").await?;
    assert_eq!(serving.read_frame().await?, b"new operation");
    serving.write_frame(b"accepted").await?;
    serving.shutdown().await?;
    assert_eq!(next.read_frame().await?, b"accepted");
    drop((serving, next));
    fixture.stop().await
}

#[tokio::test]
async fn test_bidirectional_progress_extends_relay_idle_deadline() -> Result {
    let mut fixture = Fixture::start(
        1,
        RelayLimits {
            idle_seconds: 1,
            ..RelayLimits::default()
        },
    )
    .await?;
    let mut client = fixture.clients[0]
        .handle()
        .open(fixture.destination, "echo-v1")
        .await?;
    let mut server = fixture
        .incoming
        .recv()
        .await
        .ok_or("missing active relay stream")?
        .stream;
    let started = Instant::now();
    for sequence in 0..6u8 {
        client.write_frame(&[sequence, 0, 255]).await?;
        assert_eq!(server.read_frame().await?, [sequence, 0, 255]);
        server.write_frame(&[sequence]).await?;
        assert_eq!(client.read_frame().await?, [sequence]);
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(started.elapsed() > Duration::from_secs(1));
    assert_eq!(
        fixture
            .relay
            .handle()
            .status()
            .relay_server
            .ok_or("missing relay status")?
            .active_circuits,
        1
    );
    drop((client, server));
    fixture.stop().await
}

#[test]
fn test_relay_rejects_zero_or_unbounded_rate_and_idle_limits() -> Result {
    let mut settings = config(vec![]);
    settings.advertise.push(
        Multiaddr::empty()
            .with(Protocol::Ip4(Ipv4Addr::LOCALHOST))
            .with(Protocol::Tcp(19001)),
    );
    for (bytes_per_second, idle_seconds) in [
        (0, 1),
        (49, 1),
        (1024 * 1024 * 1024 + 1, 1),
        (1024, 0),
        (1024, 3601),
    ] {
        settings.relay_server = Some(RelayLimits {
            bytes_per_second,
            idle_seconds,
            ..RelayLimits::default()
        });
        assert!(settings.validate().is_err());
    }
    settings.relay_server = Some(RelayLimits {
        bytes_per_second: 50,
        idle_seconds: 1,
        ..RelayLimits::default()
    });
    settings.validate()?;
    Ok(())
}

#[tokio::test]
async fn test_new_relay_circuit_communicates_while_another_circuit_fills_its_budget() -> Result {
    let mut fixture = Fixture::start(
        2,
        RelayLimits {
            bytes_per_second: 32 * 1024,
            idle_seconds: 10,
            ..RelayLimits::default()
        },
    )
    .await?;
    let mut bulk = fixture.clients[0]
        .handle()
        .open(fixture.destination, "echo-v1")
        .await?;
    let mut receiving = fixture
        .incoming
        .recv()
        .await
        .ok_or("missing bulk circuit")?
        .stream;
    let (started, ready) = tokio::sync::oneshot::channel();
    let mut work = JoinSet::new();
    work.spawn(async move {
        bulk.write_all(&vec![7; 2 * 1024 * 1024]).await?;
        bulk.shutdown().await
    });
    work.spawn(async move {
        let mut first = [0; 1024];
        receiving.read_exact(&mut first).await?;
        started
            .send(())
            .map_err(|_| io::Error::other("relay probe closed"))?;
        let mut remaining = Vec::new();
        receiving.read_to_end(&mut remaining).await?;
        Ok::<_, io::Error>(())
    });
    tokio::time::timeout(Duration::from_secs(3), ready).await??;
    let serving = async {
        let mut control = fixture
            .incoming
            .recv()
            .await
            .ok_or_else(|| io::Error::other("missing independent relay circuit"))?
            .stream;
        assert_eq!(control.read_frame().await?, b"control probe");
        control.write_frame(b"still usable").await?;
        control.shutdown().await
    };
    let requesting = async {
        assert_eq!(
            fixture.clients[1]
                .handle()
                .request(fixture.destination, "echo-v1", b"control probe")
                .await?,
            b"still usable"
        );
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (served, requested) = tokio::time::timeout(Duration::from_secs(6), async {
        tokio::join!(serving, requesting)
    })
    .await?;
    served?;
    requested?;
    assert!(
        work.try_join_next().is_none(),
        "bulk transfer must still be running during the probe"
    );
    work.abort_all();
    while let Some(result) = work.join_next().await {
        assert!(result.is_err_and(|error| error.is_cancelled()));
    }
    fixture.stop().await
}
