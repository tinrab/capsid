//! Immutable IPv4 TCP publication requests.

use cell_protocol::forwarding;
use serde::{Deserialize, Serialize};
use std::{io, net::Ipv4Addr, num::NonZeroU16, str::FromStr};

/// One explicit IPv4 TCP publication. An omitted CLI address means loopback.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishedPort {
    /// Address on the selected node, never the invoking client's machine.
    pub bind_address: Ipv4Addr,
    /// Nonzero host listening port.
    pub host_port: NonZeroU16,
    /// Declared TCP port inside the application's VM.
    pub guest_port: NonZeroU16,
}

impl FromStr for PublishedPort {
    type Err = String;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let value = value.strip_suffix("/tcp").unwrap_or(value);
        let fields: Vec<_> = value.split(':').collect();
        let (address, host, guest) = match fields.as_slice() {
            [host, guest] => (Ipv4Addr::LOCALHOST, *host, *guest),
            [address, host, guest] => (
                address
                    .parse()
                    .map_err(|_| "publish address must be an IPv4 literal")?,
                *host,
                *guest,
            ),
            _ => {
                return Err(
                    "publish expects [IPv4:]HOST_PORT:GUEST_PORT with TCP ports 1..65535".into(),
                );
            }
        };
        if address.is_multicast() || address == Ipv4Addr::BROADCAST {
            return Err("publish address cannot be multicast or broadcast".into());
        }
        Ok(Self {
            bind_address: address,
            host_port: host.parse().map_err(|_| "host TCP port must be 1..65535")?,
            guest_port: guest
                .parse()
                .map_err(|_| "guest TCP port must be 1..65535")?,
        })
    }
}

/// Validate request-level cardinality and duplicate or overlapping bindings.
pub fn validate(ports: &[PublishedPort]) -> io::Result<()> {
    if ports.len() > forwarding::MAX_PORTS {
        return Err(io::Error::other(
            "at most 16 TCP publications are supported",
        ));
    }
    for (index, port) in ports.iter().enumerate() {
        if port.bind_address.is_multicast() || port.bind_address == Ipv4Addr::BROADCAST {
            return Err(io::Error::other("invalid TCP publication address"));
        }
        if ports[..index].iter().any(|other| {
            other.host_port == port.host_port
                && (other.bind_address == port.bind_address
                    || other.bind_address.is_unspecified()
                    || port.bind_address.is_unspecified())
        }) {
            return Err(io::Error::other(
                "duplicate or overlapping TCP publications",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_defaults_to_loopback_and_requires_explicit_external_address() -> Result<(), String> {
        let local: PublishedPort = "8080:80".parse()?;
        assert_eq!(local.bind_address, Ipv4Addr::LOCALHOST);
        let external: PublishedPort = "0.0.0.0:8080:80/tcp".parse()?;
        assert!(external.bind_address.is_unspecified());
        Ok(())
    }

    #[test]
    fn invalid_ports_addresses_and_protocols_are_rejected() {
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
    fn wildcard_overlap_is_rejected_before_reserving_sockets()
    -> Result<(), Box<dyn std::error::Error>> {
        let wildcard = "0.0.0.0:8080:80".parse()?;
        let local = "127.0.0.1:8080:81".parse()?;
        assert!(validate(&[wildcard, local]).is_err());
        assert!(validate(&["8080:80".parse()?, "8081:80".parse()?]).is_ok());
        Ok(())
    }
}
