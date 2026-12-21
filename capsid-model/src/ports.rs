use std::{fmt, net::Ipv4Addr, num::NonZeroU16, str::FromStr};

use capsid_protocol::forwarding;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "String", into = "String")]
pub struct PublishedPort {
    pub bind_address: Ipv4Addr,

    pub host_port: NonZeroU16,

    pub guest_port: NonZeroU16,
}

impl PublishedPort {
    // Whether one host can listen for only one of the two.
    pub fn collides(&self, other: &Self) -> bool {
        self.host_port == other.host_port
            && (self.bind_address == other.bind_address
                || self.bind_address.is_unspecified()
                || other.bind_address.is_unspecified())
    }
}

impl FromStr for PublishedPort {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let value = value.strip_suffix("/tcp").unwrap_or(value);
        let fields: Vec<_> = value.split(':').collect();
        let (address, host, guest) = match fields.as_slice() {
            [host, guest] => (Ipv4Addr::LOCALHOST, *host, *guest),
            [address, host, guest] => (
                address
                    .parse()
                    .map_err(|_| Error::invalid("publish address must be an IPv4 literal"))?,
                *host,
                *guest,
            ),
            _ => {
                return Err(Error::invalid(
                    "publish expects [IPv4:]HOST_PORT:GUEST_PORT with TCP ports 1..65535",
                ));
            }
        };
        if address.is_multicast() || address == Ipv4Addr::BROADCAST {
            return Err(Error::invalid(
                "publish address cannot be multicast or broadcast",
            ));
        }
        Ok(Self {
            bind_address: address,
            host_port: host
                .parse()
                .map_err(|_| Error::invalid("host TCP port must be 1..65535"))?,
            guest_port: guest
                .parse()
                .map_err(|_| Error::invalid("guest TCP port must be 1..65535"))?,
        })
    }
}

impl fmt::Display for PublishedPort {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}:{}:{}",
            self.bind_address, self.host_port, self.guest_port
        )
    }
}

impl TryFrom<String> for PublishedPort {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<PublishedPort> for String {
    fn from(value: PublishedPort) -> Self {
        value.to_string()
    }
}

impl PublishedPort {
    pub fn same_binding(&self, other: &Self) -> bool {
        self.bind_address == other.bind_address && self.host_port == other.host_port
    }

    pub fn same_bindings(left: &[Self], right: &[Self]) -> bool {
        left.len() == right.len()
            && left
                .iter()
                .all(|binding| right.iter().any(|other| binding.same_binding(other)))
    }

    pub fn validate_all(ports: &[Self]) -> Result<()> {
        if ports.len() > forwarding::MAX_PORTS {
            return Err(Error::invalid("at most 16 TCP publications are supported"));
        }

        for (index, port) in ports.iter().enumerate() {
            if port.bind_address.is_multicast() || port.bind_address == Ipv4Addr::BROADCAST {
                return Err(Error::invalid("invalid TCP publication address"));
            }
            if ports[..index].iter().any(|other| {
                other.host_port == port.host_port
                    && (other.bind_address == port.bind_address
                        || other.bind_address.is_unspecified()
                        || port.bind_address.is_unspecified())
            }) {
                return Err(Error::invalid("duplicate or overlapping TCP publications"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_cli_defaults_to_loopback_and_requires_explicit_external_address() -> Result {
        let local: PublishedPort = "8080:80".parse()?;
        assert_eq!(local.bind_address, Ipv4Addr::LOCALHOST);
        let external: PublishedPort = "0.0.0.0:8080:80/tcp".parse()?;
        assert!(external.bind_address.is_unspecified());
        Ok(())
    }

    #[test]
    fn test_invalid_ports_addresses_and_protocols_are_rejected() {
        for input in [
            "0:80",
            "8080:0",
            "65536:80",
            "localhost:8080:80",
            "224.0.0.1:8080:80",
            "[::1]:8080:80",
            "8080:80/udp",
            "80",
            "1-2:80",
        ] {
            assert!(input.parse::<PublishedPort>().is_err(), "{input}");
        }
    }

    #[test]
    fn test_wildcard_overlap_is_rejected_before_reserving_sockets() -> Result {
        let wildcard = "0.0.0.0:8080:80".parse()?;
        let local = "127.0.0.1:8080:81".parse()?;
        assert!(PublishedPort::validate_all(&[wildcard, local]).is_err());
        assert!(PublishedPort::validate_all(&["8080:80".parse()?, "8081:80".parse()?]).is_ok());
        Ok(())
    }
}
