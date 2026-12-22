use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
    time::Duration,
};

use capsid_core::{
    range,
    units::{GIB, HOUR_MS, KIB, MIB, MINUTE_MS, bytes_usize},
};
use libp2p::{Multiaddr, PeerId, StreamProtocol, multiaddr::Protocol};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

const OPERATION_TIMEOUT_MS: u64 = 300_000;

const MIN_DURATION_MS: u64 = 1_000;

const RESERVATION_LIFETIME_MS: u64 = 600_000;

const CIRCUIT_LIFETIME_MS: u64 = 600_000;

const IDLE_TIMEOUT_MS: u64 = MINUTE_MS;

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

const MAX_STREAM_BYTES: u64 = 4 * GIB;

const MAX_BYTES_PER_SECOND: u64 = GIB;

const MAX_DURATION_MS: u64 = HOUR_MS;

const MIN_RELAY_DURATION_MS: u64 = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamClass {
    Application,

    Bulk,

    Priority,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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

    pub operation_timeout_ms: u64,

    pub gossip_bytes: usize,

    pub gossip_per_second: u32,

    pub validations: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connections: 32,
            streams: 16,
            management_streams: 24,
            management_reserved: 8,
            commands: 16,
            events: 64,
            frame_bytes: bytes_usize(MIB),
            stream_bytes: 256 * MIB,
            bulk_bytes_per_second: 8 * MIB,
            operation_timeout_ms: OPERATION_TIMEOUT_MS,
            gossip_bytes: bytes_usize(16 * KIB),
            gossip_per_second: 8,
            validations: 8,
        }
    }
}

impl Limits {
    pub(crate) fn operation_timeout(&self) -> Duration {
        Duration::from_millis(self.operation_timeout_ms)
    }

    fn validate(&self) -> Result<()> {
        range::check("limits.connections", self.connections, 1..=128)?;
        range::check("limits.streams", self.streams, 1..=256)?;
        range::check("limits.management_streams", self.management_streams, 1..=32)?;
        range::check(
            "limits.management_reserved",
            self.management_reserved,
            0..=32,
        )?;
        range::check("limits.commands", self.commands, 1..=256)?;
        range::check("limits.events", self.events, 1..=1024)?;
        range::check("limits.frame_bytes", self.frame_bytes, 1..=bytes_usize(MIB))?;
        range::check(
            "limits.stream_bytes",
            self.stream_bytes,
            1..=MAX_STREAM_BYTES,
        )?;
        range::check(
            "limits.bulk_bytes_per_second",
            self.bulk_bytes_per_second,
            50..=MAX_BYTES_PER_SECOND,
        )?;
        range::check(
            "limits.operation_timeout_ms",
            self.operation_timeout_ms,
            MIN_DURATION_MS..=MAX_DURATION_MS,
        )?;
        range::check(
            "limits.gossip_bytes",
            self.gossip_bytes,
            1..=bytes_usize(64 * KIB),
        )?;
        range::check("limits.gossip_per_second", self.gossip_per_second, 1..=64)?;
        range::check("limits.validations", self.validations, 1..=32)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RelayLimits {
    pub reservations: usize,

    pub reservation_lifetime_ms: u64,

    pub circuits: usize,

    pub circuit_lifetime_ms: u64,

    pub circuit_bytes: u64,

    pub bytes_per_second: u64,

    pub idle_timeout_ms: u64,
}

impl Default for RelayLimits {
    fn default() -> Self {
        Self {
            reservations: 16,
            reservation_lifetime_ms: RESERVATION_LIFETIME_MS,
            circuits: 16,
            circuit_lifetime_ms: CIRCUIT_LIFETIME_MS,
            circuit_bytes: 512 * MIB,
            bytes_per_second: 64 * MIB,
            idle_timeout_ms: IDLE_TIMEOUT_MS,
        }
    }
}

impl RelayLimits {
    pub(crate) fn reservation_lifetime(&self) -> Duration {
        Duration::from_millis(self.reservation_lifetime_ms)
    }

    pub(crate) fn circuit_lifetime(&self) -> Duration {
        Duration::from_millis(self.circuit_lifetime_ms)
    }

    pub(crate) fn idle_timeout(&self) -> Duration {
        Duration::from_millis(self.idle_timeout_ms)
    }

    fn validate(&self) -> Result<()> {
        range::check("relay_server.reservations", self.reservations, 1..=128)?;
        range::check(
            "relay_server.reservation_lifetime_ms",
            self.reservation_lifetime_ms,
            MIN_RELAY_DURATION_MS..=MAX_DURATION_MS,
        )?;
        range::check("relay_server.circuits", self.circuits, 1..=128)?;
        range::check(
            "relay_server.circuit_lifetime_ms",
            self.circuit_lifetime_ms,
            MIN_RELAY_DURATION_MS..=MAX_DURATION_MS,
        )?;
        range::check(
            "relay_server.circuit_bytes",
            self.circuit_bytes,
            1024..=MAX_STREAM_BYTES,
        )?;
        range::check(
            "relay_server.bytes_per_second",
            self.bytes_per_second,
            50..=MAX_BYTES_PER_SECOND,
        )?;
        range::check(
            "relay_server.idle_timeout_ms",
            self.idle_timeout_ms,
            MIN_DURATION_MS..=MAX_DURATION_MS,
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Peer {
    pub id: PeerId,

    pub addresses: Vec<Multiaddr>,

    pub protocols: BTreeSet<String>,

    pub gossip: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Management {
    pub domain: String,

    pub protocols: BTreeSet<String>,

    #[serde(default)]
    pub priority_protocols: BTreeSet<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
        self.limits.validate()?;
        if let Some(relay) = &self.relay_server {
            relay.validate()?;
            if self.advertise.is_empty() {
                return Err(Error::invalid(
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
            return Err(Error::invalid("too many configured peer entries"));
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
            return Err(Error::invalid(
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
                return Err(Error::invalid("too many peer addresses or permissions"));
            }

            for address in &peer.addresses {
                dial_address(address, peer.id)?;
            }

            if !peer.protocols.is_subset(&known) {
                return Err(Error::invalid("peer permission names an unknown protocol"));
            }

            if peers.insert(peer.id, peer.clone()).is_some() {
                return Err(Error::invalid("duplicate peer identity"));
            }
        }
        Ok(peers)
    }

    fn check_relays(&self, peers: &BTreeMap<PeerId, Peer>) -> Result<()> {
        for address in &self.relays {
            let Some(Protocol::P2p(peer)) = address.iter().last() else {
                return Err(Error::invalid("relay address requires expected PeerId"));
            };
            dial_address(address, peer)?;
            if address.iter().any(|part| part == Protocol::P2pCircuit) || !peers.contains_key(&peer)
            {
                return Err(Error::invalid("relay must be a configured direct peer"));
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
                let wire = StreamProtocol::try_from_owned(wire).map_err(|error| {
                    Error::invalid("invalid peer protocol name").with_source(error)
                })?;
                Ok((protocol.clone(), wire))
            })
            .collect()
    }

    pub(crate) fn deadline(&self) -> Duration {
        self.limits.operation_timeout()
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
        return Err(Error::invalid(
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
        return Err(Error::invalid(
            "only explicit IP/TCP addresses are supported",
        ));
    }
    Ok(())
}

fn dial_address(address: &Multiaddr, expected: PeerId) -> Result<()> {
    let mut address = address.clone();
    if address.pop() != Some(Protocol::P2p(expected)) {
        return Err(Error::invalid(
            "dial address must end with the expected PeerId",
        ));
    }

    if address.iter().last() == Some(Protocol::P2pCircuit) {
        address.pop();
        if !matches!(address.pop(), Some(Protocol::P2p(_))) {
            return Err(Error::invalid("relay path requires relay PeerId"));
        }
    }
    tcp_address(&address, Port::Explicit)
}
