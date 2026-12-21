use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    net::IpAddr,
    num::NonZeroU32,
    str::FromStr,
};

use capsid_core::{is_default, named_enum, range, string_newtype};
use ipnet::IpNet;
use serde::{Deserialize, Serialize};

use crate::{
    Name, NodeId, SharedAddressId, Validate,
    cluster::Labels,
    error::{Error, Result},
    time::UnixMillis,
};

pub const MAX_ADDRESSES: u64 = 16;

const MAX_PEERS: usize = 8;

const MAX_COMMUNITIES: usize = 32;

// What the kernel takes as the key of a TCP MD5 signature.
const MAX_PASSWORD_BYTES: usize = 80;

const GATEWAY: &str = "gateway";

// An address that several edges serve.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SharedAddress {
    pub id: SharedAddressId,

    pub name: Name,

    pub spec: AddressSpec,

    // The password itself is sealed apart and never shown.
    pub has_password: bool,

    pub created_at: UnixMillis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "WrittenSpec", into = "WrittenSpec")]
pub struct AddressSpec {
    pub address: IpAddr,

    // Which edges take it, by the labels of their workers; all if empty.
    pub edges: Labels,

    pub sharing: Sharing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sharing {
    // Every edge announces the address to the routers it peers with.
    Bgp(Bgp),

    // One edge holds the address on a local network.
    Floating(Floating),
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
struct WrittenSpec {
    address: IpAddr,

    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    edges: Labels,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    bgp: Option<Bgp>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    floating: Option<Floating>,
}

impl From<AddressSpec> for WrittenSpec {
    fn from(spec: AddressSpec) -> Self {
        let (bgp, floating) = match spec.sharing {
            Sharing::Bgp(bgp) => (Some(bgp), None),
            Sharing::Floating(floating) => (None, Some(floating)),
        };
        Self {
            address: spec.address,
            edges: spec.edges,
            bgp,
            floating,
        }
    }
}

impl TryFrom<WrittenSpec> for AddressSpec {
    type Error = Error;

    fn try_from(written: WrittenSpec) -> Result<Self> {
        let sharing = match (written.bgp, written.floating) {
            (Some(bgp), None) => Sharing::Bgp(bgp),
            (None, Some(floating)) => Sharing::Floating(floating),
            _ => {
                return Err(Error::invalid(
                    "a shared address has either a [bgp] or a [floating] table",
                ));
            }
        };
        Ok(Self {
            address: written.address,
            edges: written.edges,
            sharing,
        })
    }
}

impl Validate for AddressSpec {
    fn validate(&self) -> Result<()> {
        if !shareable(self.address) {
            return Err(Error::invalid(format!(
                "{} can't be a shared address: it must be a unicast address that other hosts reach",
                self.address
            )));
        }

        match &self.sharing {
            Sharing::Bgp(bgp) => bgp.validate_for(self.address),
            Sharing::Floating(floating) => floating.validate(),
        }
    }
}

fn shareable(address: IpAddr) -> bool {
    let local = match address {
        IpAddr::V4(address) => {
            address.is_link_local() || address.is_broadcast() || address.octets()[0] == 0
        }
        IpAddr::V6(address) => {
            address.is_unicast_link_local() || address.to_ipv4_mapped().is_some()
        }
    };
    !(local || address.is_unspecified() || address.is_loopback() || address.is_multicast())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Bgp {
    pub asn: NonZeroU32,

    pub peers: Vec<Peer>,

    // The address alone if it names no prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Option<String>"))]
    pub announce: Option<IpNet>,

    // How long a router keeps the route of an edge it no longer hears.
    #[serde(default = "default_hold_seconds")]
    pub hold_seconds: u16,

    #[serde(default, skip_serializing_if = "is_default")]
    pub bfd: bool,

    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub communities: BTreeSet<Community>,
}

fn default_hold_seconds() -> u16 {
    9
}

impl Bgp {
    pub fn prefix(&self, address: IpAddr) -> IpNet {
        self.announce.unwrap_or_else(|| IpNet::from(address))
    }

    fn validate_for(&self, address: IpAddr) -> Result<()> {
        if self.peers.is_empty() || self.peers.len() > MAX_PEERS {
            return Err(Error::invalid(format!(
                "an address has 1 to {MAX_PEERS} BGP peers"
            )));
        }

        let mut known = BTreeSet::new();
        for peer in &self.peers {
            peer.validate_for(address)?;
            if !known.insert(peer.address) {
                return Err(Error::invalid(format!(
                    "BGP peer {} is given twice",
                    peer.address
                )));
            }
        }

        if let Some(prefix) = self.announce {
            if prefix != prefix.trunc() || prefix.prefix_len() == 0 {
                return Err(Error::invalid(format!(
                    "{prefix} isn't a prefix to announce, such as {}",
                    IpNet::from(address)
                )));
            }

            if !prefix.contains(&address) {
                return Err(Error::invalid(format!(
                    "the prefix {prefix} doesn't contain {address}"
                )));
            }
        }

        range::check("hold_seconds", self.hold_seconds, 3..=240)?;
        if self.communities.len() > MAX_COMMUNITIES {
            return Err(Error::invalid(format!(
                "an address has at most {MAX_COMMUNITIES} BGP communities"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Peer {
    pub address: PeerAddress,

    pub asn: NonZeroU32,

    // How many hops away the peer is, when it is on none of the host's links.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub multihop: Option<u8>,
}

impl Peer {
    fn validate_for(&self, shared: IpAddr) -> Result<()> {
        if let Some(hops) = self.multihop {
            range::check("multihop", hops, 2..=255)?;
        }

        let same_family = match self.address {
            PeerAddress::Gateway => {
                if self.multihop.is_some() {
                    return Err(Error::invalid(
                        "the gateway is on a link of the host, so it has no `multihop`",
                    ));
                }

                // The gateway of an IPv6 host is usually a link-local address,
                // which no provider documents as a peer.
                shared.is_ipv4()
            }
            PeerAddress::Ip(address) => address.is_ipv4() == shared.is_ipv4(),
        };
        if !same_family {
            return Err(Error::invalid(format!(
                "BGP peer {} can't take a route to {shared}; name a peer by an address of the same family",
                self.address
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "String", into = "String")]
pub enum PeerAddress {
    // The host's default gateway at the time.
    Gateway,

    Ip(IpAddr),
}

impl fmt::Display for PeerAddress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Gateway => formatter.write_str(GATEWAY),
            Self::Ip(address) => address.fmt(formatter),
        }
    }
}

impl From<PeerAddress> for String {
    fn from(address: PeerAddress) -> Self {
        address.to_string()
    }
}

impl FromStr for PeerAddress {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value == GATEWAY {
            return Ok(Self::Gateway);
        }

        value.parse().map(Self::Ip).map_err(|error| {
            Error::invalid(format!(
                "a BGP peer is an IP address or `{GATEWAY}`: {value}"
            ))
            .with_source(error)
        })
    }
}

impl TryFrom<String> for PeerAddress {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

// A tag on the announced route, whose meaning the provider defines.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "String", into = "String")]
pub enum Community {
    Standard(u16, u16),
    Large(u32, u32, u32),
}

impl fmt::Display for Community {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Standard(asn, value) => write!(formatter, "{asn}:{value}"),
            Self::Large(asn, first, second) => write!(formatter, "{asn}:{first}:{second}"),
        }
    }
}

impl From<Community> for String {
    fn from(community: Community) -> Self {
        community.to_string()
    }
}

impl FromStr for Community {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let parts: Vec<&str> = value.split(':').collect();
        let community = match parts.as_slice() {
            [asn, value] => asn
                .parse()
                .and_then(|asn| Ok(Self::Standard(asn, value.parse()?))),
            [asn, first, second] => asn
                .parse()
                .and_then(|asn| Ok(Self::Large(asn, first.parse()?, second.parse()?))),
            _ => {
                return Err(Error::invalid(format!(
                    "a BGP community is written 64512:1, or 64512:1:2 for a large one: {value}"
                )));
            }
        };
        community.map_err(|error| {
            Error::invalid(format!("invalid BGP community {value}")).with_source(error)
        })
    }
}

impl TryFrom<String> for Community {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Floating {
    // The VRRP group, which no other group on the network may use.
    pub router_id: u8,

    // Between two signs of life. The address moves after three are missing.
    #[serde(default = "default_interval_ms")]
    pub interval_ms: u32,
}

fn default_interval_ms() -> u32 {
    1_000
}

impl Floating {
    fn validate(&self) -> Result<()> {
        range::check("router_id", self.router_id, 1..=255)?;
        range::check("interval_ms", self.interval_ms, 100..=10_000)?;
        // VRRP version 3 counts in hundredths of a second.
        if !self.interval_ms.is_multiple_of(10) {
            return Err(Error::invalid("interval_ms must be a multiple of 10"));
        }
        Ok(())
    }
}

string_newtype! {
    // The password of a record's BGP sessions, a TCP MD5 key.
    #[derive(Clone, PartialEq, Eq)]
    pub struct BgpPassword(String);
    error = Error;
}

impl BgpPassword {
    pub fn create(password: impl Into<String>) -> Result<Self> {
        let password = password.into();
        let plain = password
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && !matches!(byte, b'"' | b'\\'));
        if password.is_empty() || password.len() > MAX_PASSWORD_BYTES || !plain {
            return Err(Error::invalid(format!(
                "a BGP password is 1 to {MAX_PASSWORD_BYTES} printable ASCII characters without spaces, quotes, and backslashes"
            )));
        }
        Ok(Self(password))
    }
}

impl fmt::Debug for BgpPassword {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BgpPassword(..)")
    }
}

// Replaces the whole record, its password included.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PutAddress {
    pub spec: AddressSpec,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<BgpPassword>,
}

impl Validate for PutAddress {
    fn validate(&self) -> Result<()> {
        self.spec.validate()?;
        if self.password.is_some() && matches!(self.spec.sharing, Sharing::Floating(_)) {
            return Err(Error::invalid(
                "a floating address has no password; only BGP sessions do",
            ));
        }
        Ok(())
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum AddressState {
        // Clients reach this edge at the address.
        Announced = "announced",
        // Another edge holds the floating address, and this one would take it.
        Standby = "standby",
        Withdrawn = "withdrawn",
        // Given up because the node is being drained.
        Left = "left",
        Failed = "failed",
    }
}

// What an edge says of one address.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AddressStatus {
    pub state: AddressState,

    // Absent for an edge that reports nothing of the address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sessions: Vec<BgpSession>,

    // The edge's own addresses, at which another on the same link passes
    // packets on to it.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    #[cfg_attr(feature = "schema", schemars(with = "BTreeSet<String>"))]
    pub links: BTreeSet<IpNet>,

    // The other edges that this one finds on a common link.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub neighbors: BTreeSet<NodeId>,

    // The edge that gets the packets of connections this one doesn't know, if
    // it is a neighbor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passes_to: Option<NodeId>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub passed_packets: u64,

    // Open at the address.
    #[serde(default, skip_serializing_if = "is_default")]
    pub connections: u64,
}

impl AddressStatus {
    pub fn new(state: AddressState, reason: Option<String>) -> Self {
        Self {
            state,
            since: None,
            reason,
            sessions: Vec::new(),
            links: BTreeSet::new(),
            neighbors: BTreeSet::new(),
            passes_to: None,
            passed_packets: 0,
            connections: 0,
        }
    }

    // Whether clients reach the edge at the address, or would if the holder of
    // a floating one were gone.
    pub fn serves(&self) -> bool {
        matches!(self.state, AddressState::Announced | AddressState::Standby)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct BgpSession {
    pub peer: IpAddr,

    // As BIRD names it, such as Established or Active.
    pub state: String,
}

// What an edge that runs with `--edge-shared` says of every address it has.
pub type AddressReport = BTreeMap<SharedAddressId, AddressStatus>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AddressInspection {
    pub address: SharedAddress,

    // Every edge that the record selects.
    pub edges: BTreeMap<NodeId, AddressStatus>,
}

impl AddressInspection {
    pub fn announced(&self) -> usize {
        self.edges
            .values()
            .filter(|status| status.state == AddressState::Announced)
            .count()
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    const ANYCAST: &str = r#"
        address = "203.0.113.10"
        edges = { site = "ams" }

        [bgp]
        asn = 65512
        peers = [{ address = "gateway", asn = 65512 }]
    "#;

    const FLOATING: &str = r#"
        address = "192.168.1.50"

        [floating]
        router_id = 51
    "#;

    fn check(text: &str) -> Result<AddressSpec> {
        let spec: AddressSpec = toml::from_str(text)?;
        spec.validate()?;
        Ok(spec)
    }

    #[test]
    fn test_a_spec_shares_an_address_one_way() -> Result {
        let spec = check(ANYCAST)?;
        let Sharing::Bgp(bgp) = &spec.sharing else {
            return Err("not shared by BGP".into());
        };
        assert_eq!(bgp.hold_seconds, 9);
        assert_eq!(bgp.prefix(spec.address).to_string(), "203.0.113.10/32");
        assert_eq!(
            check(FLOATING)?.sharing,
            Sharing::Floating(Floating {
                router_id: 51,
                interval_ms: 1_000,
            })
        );

        let both = format!("{FLOATING}\n[bgp]\nasn = 1\npeers = []");
        assert!(check(&both).is_err_and(|error| error.to_string().contains("either")));
        assert!(check("address = \"203.0.113.10\"").is_err());
        assert_eq!(
            serde_json::from_str::<AddressSpec>(&serde_json::to_string(&spec)?)?,
            spec
        );
        Ok(())
    }

    #[test]
    fn test_a_spec_that_cannot_work_is_refused() {
        let wrong = [
            (ANYCAST, "203.0.113.10", "127.0.0.1", "unicast"),
            (ANYCAST, "203.0.113.10", "169.254.0.9", "unicast"),
            (ANYCAST, "203.0.113.10", "2001:db8::1", "same family"),
            (ANYCAST, "gateway", "router", "IP address or `gateway`"),
            (
                ANYCAST,
                "asn = 65512 }",
                "asn = 65512, multihop = 2 }",
                "`multihop`",
            ),
            (
                ANYCAST,
                "asn = 65512\n",
                "asn = 65512\nhold_seconds = 2\n",
                "hold_seconds",
            ),
            (
                ANYCAST,
                "asn = 65512\n",
                "asn = 65512\nannounce = \"198.51.100.0/24\"\n",
                "doesn't contain",
            ),
            (
                ANYCAST,
                "asn = 65512\n",
                "asn = 65512\nannounce = \"203.0.113.10/24\"\n",
                "isn't a prefix",
            ),
            (
                ANYCAST,
                "asn = 65512\n",
                "asn = 65512\ncommunities = [\"64512:70000\"]\n",
                "community",
            ),
            (FLOATING, "router_id = 51", "router_id = 0", "router_id"),
            (
                FLOATING,
                "router_id = 51",
                "router_id = 51\ninterval_ms = 105",
                "multiple of 10",
            ),
        ];
        for (spec, old, new, expected) in wrong {
            let error = check(&spec.replace(old, new))
                .err()
                .map_or_else(String::new, |error| error.to_string());
            assert!(error.contains(expected), "{new}: {error}");
        }
    }

    #[test]
    fn test_communities_keep_their_form() -> Result {
        assert_eq!(
            "64515:6000".parse::<Community>()?,
            Community::Standard(64_515, 6_000)
        );
        let large: Community = "4200000000:1:2".parse()?;
        assert_eq!(large, Community::Large(4_200_000_000, 1, 2));
        assert_eq!(large.to_string(), "4200000000:1:2");
        assert!("1".parse::<Community>().is_err());
        Ok(())
    }

    #[test]
    fn test_a_password_can_stand_in_a_configuration_file() {
        for password in ["", "a b", "a\"b", "a\\b", "a\nb", "é"] {
            assert!(BgpPassword::create(password).is_err(), "{password:?}");
        }
        let password = BgpPassword::create("hunter2#;{}");
        assert_eq!(
            password
                .as_ref()
                .map(|password| format!("{password:?}"))
                .ok(),
            Some("BgpPassword(..)".to_owned())
        );
    }
}
