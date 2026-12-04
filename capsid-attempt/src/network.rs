use std::net::Ipv4Addr;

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
