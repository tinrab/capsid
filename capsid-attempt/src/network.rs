use std::net::{IpAddr, Ipv4Addr};

use capsid_error::{Error, Result};
use ipnet::Ipv4Net;
use serde::{Deserialize, Serialize};

pub const BLOCKED: &str = include_str!("../rules/blocked4.nft");

const MAX_PROTECTED_ADDRESSES: usize = 256;

pub const DEFAULT_DNS_UPSTREAM: Ipv4Addr = Ipv4Addr::new(1, 1, 1, 1);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkOptions {
    pub dns_upstream: Ipv4Addr,

    pub protected_addresses: Vec<Ipv4Addr>,
}

impl Default for NetworkOptions {
    fn default() -> Self {
        Self {
            dns_upstream: DEFAULT_DNS_UPSTREAM,
            protected_addresses: Vec::new(),
        }
    }
}

impl NetworkOptions {
    pub fn validate(&self) -> Result<()> {
        if self.protected_addresses.len() > MAX_PROTECTED_ADDRESSES
            || self.protected_addresses.contains(&self.dns_upstream)
            || blocked_networks()?
                .iter()
                .any(|network| network.contains(&self.dns_upstream))
        {
            return Err(Error::invalid(format!(
                "egress requires a public IPv4 DNS upstream and at most \
                 {MAX_PROTECTED_ADDRESSES} protected addresses"
            )));
        }
        Ok(())
    }
}

pub fn blocked_networks() -> Result<Vec<Ipv4Net>> {
    let invalid = || Error::internal("invalid embedded destination policy");
    let value = BLOCKED
        .split_once("= {")
        .and_then(|(_, rest)| rest.split_once('}'))
        .map(|(value, _)| value)
        .ok_or_else(invalid)?;
    value
        .split(',')
        .map(|network| {
            network
                .trim()
                .parse()
                .map_err(|error| invalid().with_source(error))
        })
        .collect()
}

// Whether `address` is outside the ranges no tenant traffic may reach.
pub fn is_public(address: IpAddr) -> Result<bool> {
    Ok(match address {
        IpAddr::V4(address) => !blocked_networks()?
            .iter()
            .any(|network| network.contains(&address)),
        IpAddr::V6(address) => {
            if let Some(mapped) = address.to_ipv4_mapped() {
                is_public(IpAddr::V4(mapped))?
            } else {
                let first = address.segments()[0];
                // Global unicast only: not loopback, unspecified, unique
                // local (fc00::/7), link local (fe80::/10), or multicast.
                (first & 0xe000) == 0x2000
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_addresses_outside_the_blocked_ranges_are_public() -> Result<()> {
        for (address, expected) in [
            ("127.0.0.1", false),
            ("10.1.2.3", false),
            ("169.254.169.254", false),
            ("8.8.8.8", true),
            ("::1", false),
            ("fd00::1", false),
            ("::ffff:10.0.0.1", false),
            ("2001:4860:4860::8888", true),
        ] {
            let parsed: IpAddr = address
                .parse()
                .map_err(|error| Error::invalid("test address").with_source(error))?;
            assert_eq!(is_public(parsed)?, expected, "{address}");
        }
        Ok(())
    }
}
