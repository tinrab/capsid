use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::time::Duration;

use libp2p::{Multiaddr, PeerId, StreamProtocol, multiaddr::Protocol};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

/// Hard resource limits for a peer runtime, including the application interface.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    /// Total established direct and relayed connections.
    pub connections: u32,
    /// Simultaneous application streams, including pending opens.
    pub streams: usize,
    /// Additional stream permits reserved for explicitly configured management protocols.
    pub management_streams: usize,
    /// Management permits unavailable to protocols outside `priority_protocols`.
    pub management_reserved: usize,
    /// Commands waiting for the swarm owner.
    pub commands: usize,
    /// Events retained before a subscriber reports lag.
    pub events: usize,
    /// Maximum bytes in a framed application request or response.
    pub frame_bytes: usize,
    /// Maximum bytes read or written through one raw stream.
    pub stream_bytes: u64,
    /// Shared bytes per second read or written by non-priority streams.
    pub bulk_bytes_per_second: u64,
    /// Absolute stream lifetime, including connection establishment.
    pub operation_seconds: u64,
    /// Maximum bytes in a gossip payload.
    pub gossip_bytes: usize,
    /// Total incoming gossip messages per second, and local publishes per second.
    pub gossip_per_second: u32,
    /// Simultaneous application validation calls.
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

/// Circuit Relay v2 server bounds. Only configured peers can connect to the server.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RelayLimits {
    /// Concurrent reservations across all peers.
    pub reservations: usize,
    /// Reservation lifetime before renewal is required.
    pub reservation_seconds: u64,
    /// Concurrent relayed circuits.
    pub circuits: usize,
    /// Maximum circuit lifetime, independent of the application deadline.
    pub circuit_seconds: u64,
    /// Maximum total bytes per circuit, including all multiplexed streams.
    pub circuit_bytes: u64,
    /// Shared bytes per second read or written on this relay server's substreams.
    /// Forwarded bytes consume allowance on both circuit legs.
    pub bytes_per_second: u64,
    /// Close a substream after this many seconds without a successful read or write.
    /// Traffic in either direction keeps the substream active.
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

/// Explicit permission and addresses for one authenticated peer.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Peer {
    /// Expected Noise identity. Addresses must contain this identity.
    pub id: PeerId,
    /// Supported TCP or explicit relay addresses. Empty permits inbound connections only.
    pub addresses: Vec<Multiaddr>,
    /// Application protocol names this peer may open or receive.
    pub protocols: BTreeSet<String>,
    /// Whether this peer may publish application gossip.
    pub gossip: bool,
}

/// Separate management protocol domain. This enables negotiation, never enrollment authority.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Management {
    /// Cluster identity used to isolate management protocol negotiation.
    pub domain: String,
    /// Versioned management protocol names. Application peers receive none implicitly.
    pub protocols: BTreeSet<String>,
    /// Management protocols protected from bulk streams and local application calls.
    #[serde(default)]
    pub priority_protocols: BTreeSet<String>,
}

/// Explicit opt-in configuration. Deserialization alone does not open sockets.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Public application network domain, not a credential.
    pub network: String,
    /// Local TCP listeners. TCP port zero is allowed for standalone use.
    pub listen: Vec<Multiaddr>,
    /// Operator-selected public addresses; never inferred from an untrusted Identify response.
    #[serde(default)]
    pub advertise: Vec<Multiaddr>,
    /// Explicit peer identities and permissions, including relays.
    #[serde(default)]
    pub peers: Vec<Peer>,
    /// Versioned application protocol names, for example `objects-v1`.
    #[serde(default)]
    pub protocols: BTreeSet<String>,
    /// Explicit management domain for an embedding Cell role. Absent for standalone applications.
    #[serde(default)]
    pub management: Option<Management>,
    /// Allowed application topic names. Subscriptions are explicit runtime operations.
    #[serde(default)]
    pub topics: BTreeSet<String>,
    /// Relay addresses ending in the relay's PeerId. Request a reservation on each.
    #[serde(default)]
    pub relays: Vec<Multiaddr>,
    /// Enable an explicitly authorized relay server when present.
    #[serde(default)]
    pub relay_server: Option<RelayLimits>,
    /// Runtime resource budgets.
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
    /// Explicit transport addresses, including relay hops and advertised listeners.
    /// Identify responses and other remotely learned addresses are excluded.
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

    /// Validate all configuration before creating a swarm or opening listeners.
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
