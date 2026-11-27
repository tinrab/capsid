use std::{collections::BTreeSet, fmt, num::NonZeroU16, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::{
    NetworkId, PublishedPort,
    error::{Error, Result},
};

pub const MAX_PORTS: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DnsLabel(String);

impl DnsLabel {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for DnsLabel {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
        if value.is_empty()
            || value.len() > 63
            || value == "localhost"
            || value.bytes().all(|b| b.is_ascii_digit())
            || value.parse::<NetworkId>().is_ok()
            || !value.bytes().all(|b| alnum(b) || b == b'-')
            || !value.as_bytes().first().is_some_and(|&b| alnum(b))
            || !value.as_bytes().last().is_some_and(|&b| alnum(b))
        {
            return Err(Error::invalid(
                "private names must be lowercase DNS labels, excluding numeric labels, UUIDs, and localhost",
            ));
        }
        Ok(Self(value.to_owned()))
    }
}

impl fmt::Display for DnsLabel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl TryFrom<String> for DnsLabel {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<DnsLabel> for String {
    fn from(value: DnsLabel) -> Self {
        value.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ServicePort {
    pub service: DnsLabel,

    pub port: NonZeroU16,
}

impl FromStr for ServicePort {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (name, port) = value
            .split_once(':')
            .ok_or_else(|| Error::invalid("expected private service NAME:PORT"))?;
        if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Error::invalid("invalid private TCP port"));
        }
        Ok(Self {
            service: name.parse()?,
            port: port
                .parse()
                .map_err(|_| Error::invalid("private TCP port must be between 1 and 65535"))?,
        })
    }
}

impl fmt::Display for ServicePort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.service, self.port)
    }
}

impl TryFrom<String> for ServicePort {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<ServicePort> for String {
    fn from(value: ServicePort) -> Self {
        value.to_string()
    }
}

impl ServicePort {
    pub fn validate_distinct(ports: &[Self]) -> Result<()> {
        let mut seen = BTreeSet::new();
        if ports.iter().any(|p| !seen.insert(p)) {
            return Err(Error::invalid("duplicate private service port"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attachment {
    pub network: NetworkId,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provide: Vec<ServicePort>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow: Vec<ServicePort>,
}

impl Attachment {
    pub fn validate(&self) -> Result<()> {
        if self.provide.len() > MAX_PORTS || self.allow.len() > MAX_PORTS {
            return Err(Error::invalid(
                "private attachment exceeds 16 provided ports or access rules",
            ));
        }

        ServicePort::validate_distinct(&self.provide)?;
        ServicePort::validate_distinct(&self.allow)
    }
}

pub fn tcp_ports(
    published_ports: &[PublishedPort],
    attachment: Option<&Attachment>,
) -> Result<BTreeSet<NonZeroU16>> {
    let ports: BTreeSet<_> = published_ports
        .iter()
        .map(|p| p.guest_port)
        .chain(
            attachment
                .into_iter()
                .flat_map(|a| a.provide.iter().map(|p| p.port)),
        )
        .collect();
    if ports.len() > cell_protocol::forwarding::MAX_PORTS {
        return Err(Error::invalid(
            "too many combined private and published TCP ports",
        ));
    }
    Ok(ports)
}
