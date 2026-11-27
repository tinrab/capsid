#![allow(
    dead_code,
    reason = "each test binary uses a different subset of the fixtures"
)]

use std::{collections::BTreeSet, error::Error, net::Ipv4Addr, time::Duration};

use cell_p2p::{Config, Limits, Multiaddr, Peer, PeerId, Runtime};
use libp2p::multiaddr::Protocol;

pub type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

pub const ECHO: &str = "echo-v1";

pub const TOPIC: &str = "objects";

const LISTEN_TIMEOUT: Duration = Duration::from_secs(10);

pub fn localhost() -> Multiaddr {
    Multiaddr::empty()
        .with(Protocol::Ip4(Ipv4Addr::LOCALHOST))
        .with(Protocol::Tcp(0))
}

pub fn config(network: &str, peers: Vec<Peer>) -> Config {
    Config {
        network: network.into(),
        listen: vec![localhost()],
        advertise: vec![],
        peers,
        protocols: BTreeSet::from([ECHO.into()]),
        management: None,
        topics: BTreeSet::from([TOPIC.into()]),
        relays: vec![],
        relay_server: None,
        limits: Limits {
            operation_timeout: Duration::from_secs(5),
            ..Limits::default()
        },
    }
}

pub fn peer(id: PeerId, addresses: Vec<Multiaddr>) -> Peer {
    Peer {
        id,
        addresses,
        protocols: BTreeSet::from([ECHO.into()]),
        gossip: false,
    }
}

pub async fn listening(runtime: &Runtime) -> Result<Multiaddr> {
    let address = tokio::time::timeout(LISTEN_TIMEOUT, async {
        loop {
            let status = runtime.handle().status();
            if let Some(address) = status.listen.first() {
                break address.clone().with(Protocol::P2p(status.peer));
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(address)
}
