use std::net::Ipv4Addr;

use serde::{Deserialize, Serialize};

use super::policy;
use crate::error::{Error, Result};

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
            || policy::blocked_networks()?
                .iter()
                .any(|network| network.contains(&self.dns_upstream))
        {
            return Err(Error::invalid(
                "egress requires a public IPv4 DNS upstream and at most 256 protected addresses",
            ));
        }
        Ok(())
    }
}
