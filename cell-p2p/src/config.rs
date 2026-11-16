use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
    time::Duration,
};

use libp2p::{Multiaddr, PeerId, StreamProtocol, multiaddr::Protocol};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub connections: u32,

    pub streams: usize,

    pub management_streams: usize,

    pub management_reserved: usize,

    pub commands: usize,

    pub events: usize,

    pub frame_bytes: usize,

    pub stream_bytes: u64,

    pub bulk_bytes_per_second: u64,

    pub operation_seconds: u64,

    pub gossip_bytes: usize,

    pub gossip_per_second: u32,

    pub validations: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connections: 32,
            streams: 32,
            management_streams: 8,
            management_reserved: 2,
            commands: 32,
            events: 64,
            frame_bytes: 1024 * 1024,
            stream_bytes: 256 * 1024 * 1024,
            bulk_bytes_per_second: 8 * 1024 * 1024,
            operation_seconds: 300,
            gossip_bytes: 16 * 1024,
            gossip_per_second: 8,
            validations: 8,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RelayLimits {
    pub reservations: usize,

    pub reservation_seconds: u64,

    pub circuits: usize,

    pub circuit_seconds: u64,

    pub circuit_bytes: u64,

    pub bytes_per_second: u64,

    pub idle_seconds: u64,
}

impl Default for RelayLimits {
    fn default() -> Self {
        Self {
            reservations: 16,
            reservation_seconds: 600,
            circuits: 16,
            circuit_seconds: 600,
            circuit_bytes: 512 * 1024 * 1024,
            bytes_per_second: 64 * 1024 * 1024,
            idle_seconds: 60,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Peer {
    pub id: PeerId,

    pub addresses: Vec<Multiaddr>,

    pub protocols: BTreeSet<String>,

    pub gossip: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Management {
    pub domain: String,

    pub protocols: BTreeSet<String>,

    #[serde(default)]
    pub priority_protocols: BTreeSet<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub network: String,

    pub listen: Vec<Multiaddr>,

    #[serde(default)]
    pub advertise: Vec<Multiaddr>,

    #[serde(default)]
    pub peers: Vec<Peer>,

    #[serde(default)]
    pub protocols: BTreeSet<String>,

    #[serde(default)]
    pub management: Option<Management>,

    #[serde(default)]
    pub topics: BTreeSet<String>,

    #[serde(default)]
    pub relays: Vec<Multiaddr>,

    #[serde(default)]
    pub relay_server: Option<RelayLimits>,

    #[serde(default)]
    pub limits: Limits,
}

pub(crate) struct Validated {
    pub config: Config,
    pub peers: BTreeMap<PeerId, Peer>,
    pub protocols: BTreeMap<String, StreamProtocol>,
    pub management_protocols: BTreeSet<String>,
}

impl Config {
    pub fn ip_addresses(&self) -> BTreeSet<IpAddr> {
        self.listen
            .iter()
            .chain(&self.advertise)
            .chain(&self.relays)
            .chain(self.peers.iter().flat_map(|peer| &peer.addresses))
            .flat_map(|address| {
                address.iter().filter_map(|part| match part {
                    Protocol::Ip4(ip) => Some(IpAddr::V4(ip)),
                    Protocol::Ip6(ip) => Some(IpAddr::V6(ip).to_canonical()),
                    _ => None,
                })
            })
            .collect()
    }

    pub(crate) fn has_priority(&self) -> bool {
        self.management
            .as_ref()
            .is_some_and(|management| !management.priority_protocols.is_empty())
    }

    pub(crate) fn priority(&self, protocol: &str) -> bool {
        self.management
            .as_ref()
            .is_some_and(|management| management.priority_protocols.contains(protocol))
    }

    pub fn validate(&self) -> Result<()> {
        self.clone().validated().map(|_| ())
    }

    pub(crate) fn validated(self) -> Result<Validated> {
        name(&self.network)?;
        if self.peers.len() > 128
            || self.listen.len() > 8
            || self.advertise.len() > 8
            || self.relays.len() > 4
            || self.protocols.len() > 16
            || self.topics.len() > 16
        {
            return Err(Error::Configuration("too many configured entries"));
        }

        let limits = &self.limits;
        if !(1..=128).contains(&limits.connections)
            || !(1..=256).contains(&limits.streams)
            || !(1..=32).contains(&limits.management_streams)
            || limits.management_reserved > 32
            || !(1..=256).contains(&limits.commands)
            || !(1..=1024).contains(&limits.events)
            || !(1..=1024 * 1024).contains(&limits.frame_bytes)
            || !(1..=4 * 1024 * 1024 * 1024).contains(&limits.stream_bytes)
            || !(50..=1024 * 1024 * 1024).contains(&limits.bulk_bytes_per_second)
            || !(1..=3600).contains(&limits.operation_seconds)
            || !(1..=64 * 1024).contains(&limits.gossip_bytes)
            || !(1..=64).contains(&limits.gossip_per_second)
            || !(1..=32).contains(&limits.validations)
        {
            return Err(Error::Configuration(
                "resource limit outside supported bounds",
            ));
        }

        if let Some(relay) = &self.relay_server
            && (!(1..=128).contains(&relay.reservations)
                || !(10..=3600).contains(&relay.reservation_seconds)
                || !(1..=128).contains(&relay.circuits)
                || !(10..=3600).contains(&relay.circuit_seconds)
                || !(1024..=4 * 1024 * 1024 * 1024).contains(&relay.circuit_bytes)
                || !(50..=1024 * 1024 * 1024).contains(&relay.bytes_per_second)
                || !(1..=3600).contains(&relay.idle_seconds))
        {
            return Err(Error::Configuration("relay limit outside supported bounds"));
        }

        if self.relay_server.is_some() && self.advertise.is_empty() {
            return Err(Error::Configuration(
                "relay server requires an advertised reservation address",
            ));
        }

        for address in &self.listen {
            tcp_address(address, true)?;
        }

        for address in &self.advertise {
            tcp_address(address, false)?;
        }

        let management_protocols = if let Some(management) = &self.management {
            name(&management.domain)?;
            if management.protocols.is_empty()
                || management.protocols.len() > 4
                || !management.protocols.is_disjoint(&self.protocols)
                || !management
                    .priority_protocols
                    .is_subset(&management.protocols)
                || !management.priority_protocols.is_empty()
                    && (limits.management_reserved == 0
                        || limits.management_reserved > limits.management_streams)
            {
                return Err(Error::Configuration(
                    "invalid or overlapping management protocols",
                ));
            }
            management.protocols.clone()
        } else {
            BTreeSet::new()
        };
        let all_protocols = self
            .protocols
            .union(&management_protocols)
            .cloned()
            .collect();
        let mut peers = BTreeMap::new();
        for peer in &self.peers {
            if peer.addresses.len() > 8 || peer.protocols.len() > 16 {
                return Err(Error::Configuration(
                    "too many peer addresses or permissions",
                ));
            }

            for address in &peer.addresses {
                dial_address(address, peer.id)?;
            }

            if !peer.protocols.is_subset(&all_protocols) {
                return Err(Error::Configuration(
                    "peer permission names an unknown protocol",
                ));
            }
            if peers.insert(peer.id, peer.clone()).is_some() {
                return Err(Error::Configuration("duplicate peer identity"));
            }
        }

        for address in &self.relays {
            let Some(Protocol::P2p(peer)) = address.iter().last() else {
                return Err(Error::Configuration(
                    "relay address requires expected PeerId",
                ));
            };
            dial_address(address, peer)?;
            if address.iter().any(|part| part == Protocol::P2pCircuit) || !peers.contains_key(&peer)
            {
                return Err(Error::Configuration(
                    "relay must be a configured direct peer",
                ));
            }
        }

        let mut protocols = BTreeMap::new();
        for protocol in &self.protocols {
            name(protocol)?;
            let wire = format!("/cell/application/{}/{protocol}/1", self.network);
            protocols.insert(
                protocol.clone(),
                StreamProtocol::try_from_owned(wire)
                    .map_err(|_| Error::Configuration("invalid protocol"))?,
            );
        }

        if let Some(management) = &self.management {
            for protocol in &management.protocols {
                name(protocol)?;
                let wire = format!("/cell/management/{}/{protocol}/1", management.domain);
                protocols.insert(
                    protocol.clone(),
                    StreamProtocol::try_from_owned(wire)
                        .map_err(|_| Error::Configuration("invalid management protocol"))?,
                );
            }
        }

        for topic in &self.topics {
            name(topic)?;
        }
        Ok(Validated {
            config: self,
            peers,
            protocols,
            management_protocols,
        })
    }

    pub(crate) fn deadline(&self) -> Duration {
        Duration::from_secs(self.limits.operation_seconds)
    }

    pub(crate) fn topic(&self, name: &str) -> String {
        format!("/cell/application/{}/gossip/1/{name}", self.network)
    }
}

fn name(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(Error::Configuration(
            "names require 1 to 64 ASCII letters, digits, hyphens, or underscores",
        ));
    }
    Ok(())
}

fn tcp_address(address: &Multiaddr, allow_zero: bool) -> Result<()> {
    let mut parts = address.iter();
    if !matches!(parts.next(), Some(Protocol::Ip4(_) | Protocol::Ip6(_)))
        || !matches!(parts.next(), Some(Protocol::Tcp(port)) if allow_zero || port != 0)
        || parts.next().is_some()
    {
        return Err(Error::Configuration(
            "only explicit IP/TCP addresses are supported",
        ));
    }
    Ok(())
}

fn dial_address(address: &Multiaddr, expected: PeerId) -> Result<()> {
    let mut address = address.clone();
    if address.pop() != Some(Protocol::P2p(expected)) {
        return Err(Error::Configuration(
            "dial address must end with the expected PeerId",
        ));
    }

    if address.iter().last() == Some(Protocol::P2pCircuit) {
        address.pop();
        if !matches!(address.pop(), Some(Protocol::P2p(_))) {
            return Err(Error::Configuration("relay path requires relay PeerId"));
        }
    }
    tcp_address(&address, false)
}
