use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
    time::Duration,
};

use libp2p::{Multiaddr, PeerId, StreamProtocol, multiaddr::Protocol};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(300);

const MIN_DURATION: Duration = Duration::from_secs(1);

const RESERVATION_LIFETIME: Duration = Duration::from_secs(600);

const CIRCUIT_LIFETIME: Duration = Duration::from_secs(600);

const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

const MAX_PEERS: usize = 128;

const MAX_LISTEN: usize = 8;

const MAX_ADVERTISE: usize = 8;

const MAX_RELAYS: usize = 4;

const MAX_PROTOCOLS: usize = 16;

const MAX_TOPICS: usize = 16;

const MAX_MANAGEMENT_PROTOCOLS: usize = 4;

const MAX_PEER_ADDRESSES: usize = 8;

const MAX_PEER_PROTOCOLS: usize = 16;

const MAX_NAME_BYTES: usize = 64;

const MAX_STREAM_BYTES: u64 = 4 * 1024 * 1024 * 1024;

const MAX_BYTES_PER_SECOND: u64 = 1024 * 1024 * 1024;

const MAX_DURATION: Duration = Duration::from_secs(3600);

const MIN_RELAY_DURATION: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StreamClass {
    Application,

    Bulk,

    Priority,
}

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

    #[serde(rename = "operation_timeout_ms", with = "crate::millis")]
    pub operation_timeout: Duration,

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
            operation_timeout: OPERATION_TIMEOUT,
            gossip_bytes: 16 * 1024,
            gossip_per_second: 8,
            validations: 8,
        }
    }
}

impl Limits {
    fn check(&self) -> Result<()> {
        let valid = (1..=128).contains(&self.connections)
            && (1..=256).contains(&self.streams)
            && (1..=32).contains(&self.management_streams)
            && self.management_reserved <= 32
            && (1..=256).contains(&self.commands)
            && (1..=1024).contains(&self.events)
            && (1..=1024 * 1024).contains(&self.frame_bytes)
            && (1..=MAX_STREAM_BYTES).contains(&self.stream_bytes)
            && (50..=MAX_BYTES_PER_SECOND).contains(&self.bulk_bytes_per_second)
            && (MIN_DURATION..=MAX_DURATION).contains(&self.operation_timeout)
            && (1..=64 * 1024).contains(&self.gossip_bytes)
            && (1..=64).contains(&self.gossip_per_second)
            && (1..=32).contains(&self.validations);
        if !valid {
            return Err(Error::Configuration(
                "resource limit outside supported bounds",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RelayLimits {
    pub reservations: usize,

    #[serde(rename = "reservation_lifetime_ms", with = "crate::millis")]
    pub reservation_lifetime: Duration,

    pub circuits: usize,

    #[serde(rename = "circuit_lifetime_ms", with = "crate::millis")]
    pub circuit_lifetime: Duration,

    pub circuit_bytes: u64,

    pub bytes_per_second: u64,

    #[serde(rename = "idle_timeout_ms", with = "crate::millis")]
    pub idle_timeout: Duration,
}

impl Default for RelayLimits {
    fn default() -> Self {
        Self {
            reservations: 16,
            reservation_lifetime: RESERVATION_LIFETIME,
            circuits: 16,
            circuit_lifetime: CIRCUIT_LIFETIME,
            circuit_bytes: 512 * 1024 * 1024,
            bytes_per_second: 64 * 1024 * 1024,
            idle_timeout: IDLE_TIMEOUT,
        }
    }
}

impl RelayLimits {
    fn check(&self) -> Result<()> {
        let valid = (1..=128).contains(&self.reservations)
            && (MIN_RELAY_DURATION..=MAX_DURATION).contains(&self.reservation_lifetime)
            && (1..=128).contains(&self.circuits)
            && (MIN_RELAY_DURATION..=MAX_DURATION).contains(&self.circuit_lifetime)
            && (1024..=MAX_STREAM_BYTES).contains(&self.circuit_bytes)
            && (50..=MAX_BYTES_PER_SECOND).contains(&self.bytes_per_second)
            && (MIN_DURATION..=MAX_DURATION).contains(&self.idle_timeout);
        if !valid {
            return Err(Error::Configuration("relay limit outside supported bounds"));
        }
        Ok(())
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

    pub(crate) fn class(&self, protocol: &str) -> StreamClass {
        match &self.management {
            Some(management) if management.priority_protocols.contains(protocol) => {
                StreamClass::Priority
            }
            Some(management) if management.protocols.contains(protocol) => StreamClass::Bulk,
            _ => StreamClass::Application,
        }
    }

    pub fn validate(&self) -> Result<()> {
        self.clone().validated().map(|_| ())
    }

    pub(crate) fn validated(self) -> Result<Validated> {
        self.check_counts()?;
        self.limits.check()?;
        if let Some(relay) = &self.relay_server {
            relay.check()?;
            if self.advertise.is_empty() {
                return Err(Error::Configuration(
                    "relay server requires an advertised reservation address",
                ));
            }
        }

        for address in &self.listen {
            tcp_address(address, Port::AnyOrZero)?;
        }

        for address in &self.advertise {
            tcp_address(address, Port::Explicit)?;
        }

        let peers = self.permissions(&self.management_protocols()?)?;
        self.check_relays(&peers)?;
        for topic in &self.topics {
            name(topic)?;
        }
        Ok(Validated {
            protocols: self.wire_protocols()?,
            config: self,
            peers,
        })
    }

    fn check_counts(&self) -> Result<()> {
        name(&self.network)?;
        if self.peers.len() > MAX_PEERS
            || self.listen.len() > MAX_LISTEN
            || self.advertise.len() > MAX_ADVERTISE
            || self.relays.len() > MAX_RELAYS
            || self.protocols.len() > MAX_PROTOCOLS
            || self.topics.len() > MAX_TOPICS
        {
            return Err(Error::Configuration("too many configured entries"));
        }
        Ok(())
    }

    fn management_protocols(&self) -> Result<BTreeSet<String>> {
        let Some(management) = &self.management else {
            return Ok(BTreeSet::new());
        };
        name(&management.domain)?;
        let reserved = self.limits.management_reserved;
        if management.protocols.is_empty()
            || management.protocols.len() > MAX_MANAGEMENT_PROTOCOLS
            || !management.protocols.is_disjoint(&self.protocols)
            || !management
                .priority_protocols
                .is_subset(&management.protocols)
            || !management.priority_protocols.is_empty()
                && (reserved == 0 || reserved > self.limits.management_streams)
        {
            return Err(Error::Configuration(
                "invalid or overlapping management protocols",
            ));
        }
        Ok(management.protocols.clone())
    }

    fn permissions(&self, management: &BTreeSet<String>) -> Result<BTreeMap<PeerId, Peer>> {
        let known: BTreeSet<_> = self.protocols.union(management).cloned().collect();
        let mut peers = BTreeMap::new();
        for peer in &self.peers {
            if peer.addresses.len() > MAX_PEER_ADDRESSES
                || peer.protocols.len() > MAX_PEER_PROTOCOLS
            {
                return Err(Error::Configuration(
                    "too many peer addresses or permissions",
                ));
            }

            for address in &peer.addresses {
                dial_address(address, peer.id)?;
            }

            if !peer.protocols.is_subset(&known) {
                return Err(Error::Configuration(
                    "peer permission names an unknown protocol",
                ));
            }

            if peers.insert(peer.id, peer.clone()).is_some() {
                return Err(Error::Configuration("duplicate peer identity"));
            }
        }
        Ok(peers)
    }

    fn check_relays(&self, peers: &BTreeMap<PeerId, Peer>) -> Result<()> {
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
        Ok(())
    }

    fn wire_protocols(&self) -> Result<BTreeMap<String, StreamProtocol>> {
        let application = self.protocols.iter().map(|protocol| {
            (
                protocol,
                format!("/capsid/application/{}/{protocol}/1", self.network),
            )
        });
        let management = self.management.iter().flat_map(|management| {
            management.protocols.iter().map(|protocol| {
                (
                    protocol,
                    format!("/capsid/management/{}/{protocol}/1", management.domain),
                )
            })
        });
        application
            .chain(management)
            .map(|(protocol, wire)| {
                name(protocol)?;
                let wire = StreamProtocol::try_from_owned(wire)
                    .map_err(|_| Error::Configuration("invalid protocol"))?;
                Ok((protocol.clone(), wire))
            })
            .collect()
    }

    pub(crate) fn deadline(&self) -> Duration {
        self.limits.operation_timeout
    }

    pub(crate) fn topic(&self, name: &str) -> String {
        format!("/capsid/application/{}/gossip/1/{name}", self.network)
    }
}

#[derive(Clone, Copy)]
enum Port {
    AnyOrZero,

    Explicit,
}

fn name(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > MAX_NAME_BYTES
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

fn tcp_address(address: &Multiaddr, port: Port) -> Result<()> {
    let mut parts = address.iter();
    if !matches!(parts.next(), Some(Protocol::Ip4(_) | Protocol::Ip6(_)))
        || !matches!(parts.next(), Some(Protocol::Tcp(number)) if matches!(port, Port::AnyOrZero) || number != 0)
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
    tcp_address(&address, Port::Explicit)
}
