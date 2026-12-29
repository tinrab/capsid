use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::NonZeroU16,
    str::FromStr,
};

use capsid_core::{is_default, named_enum};
use serde::{Deserialize, Serialize};

use crate::{
    Name, SecretName, Validate,
    egress::{
        EgressPolicy, PolicyReference,
        host::{self, HostPattern, Hostname},
    },
    error::{Error, Result},
};

const HTTPS_PORT: NonZeroU16 = NonZeroU16::new(443).unwrap();

pub const MAX_BROKERS: usize = 8;

const MAX_HOSTS: usize = 64;

// `HOST[:PORT]`: a host that programs may reach, or with `*.` in front every
// host below it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AllowedHost {
    pub host: HostPattern,

    pub port: NonZeroU16,
}

capsid_core::text_serde!(AllowedHost);

impl fmt::Display for AllowedHost {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.host.fmt(formatter)?;
        write_port(formatter, self.port)
    }
}

impl FromStr for AllowedHost {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (host, port) = match value.split_once(':') {
            Some((host, port)) => (host, host::port(port)?),
            None => (value, HTTPS_PORT),
        };
        Ok(Self {
            host: HostPattern::create(host)?,
            port,
        })
    }
}

named_enum! {
    // The header in which an API takes its credential.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum CredentialHeader {
        #[default]
        Authorization = "authorization",
        ApiKey = "x-api-key",
    }
}

impl CredentialHeader {
    // What APIs expect in front of the credential.
    pub fn usual_prefix(self) -> &'static str {
        match self {
            Self::Authorization => "Bearer ",
            Self::ApiKey => "",
        }
    }
}

// `SECRET@HOST[:PORT][:HEADER]`: an API that programs reach through a broker,
// which adds the secret to their requests outside the sandbox.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct BrokeredHost {
    pub secret: SecretName,

    pub host: Hostname,

    pub port: NonZeroU16,

    pub header: CredentialHeader,
}

capsid_core::text_serde!(BrokeredHost);

impl fmt::Display for BrokeredHost {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}@{}", self.secret, self.host)?;
        write_port(formatter, self.port)?;
        if self.header != CredentialHeader::default() {
            write!(formatter, ":{}", self.header)?;
        }
        Ok(())
    }
}

impl FromStr for BrokeredHost {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (secret, upstream) = value.split_once('@').ok_or_else(|| {
            Error::invalid(format!(
                "a broker is SECRET@HOST, with :PORT and :HEADER if it needs them: {value}"
            ))
        })?;
        let (host, options) = match upstream.split_once(':') {
            Some((host, options)) => (host, Some(options)),
            None => (upstream, None),
        };
        // A header's name starts with a letter, so the first option alone
        // says which of the two it is.
        let (port, header) = match options {
            Some(options) if options.starts_with(|first: char| first.is_ascii_digit()) => {
                match options.split_once(':') {
                    Some((port, header)) => (Some(port), Some(header)),
                    None => (Some(options), None),
                }
            }
            header => (None, header),
        };
        Ok(Self {
            secret: secret.parse()?,
            host: host.parse()?,
            port: port.map(host::port).transpose()?.unwrap_or(HTTPS_PORT),
            header: header
                .map(CredentialHeader::from_str)
                .transpose()?
                .unwrap_or_default(),
        })
    }
}

fn write_port(formatter: &mut fmt::Formatter<'_>, port: NonZeroU16) -> fmt::Result {
    if port == HTTPS_PORT {
        return Ok(());
    }

    write!(formatter, ":{port}")
}

// The hosts that a launch may reach, or all public ones, and the brokers that
// it may use, each under the name that programs in the sandbox know it by.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "EgressAllowed"))]
#[serde(default, deny_unknown_fields)]
pub struct Allowed {
    #[serde(skip_serializing_if = "is_default")]
    pub public: bool,

    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub hosts: BTreeSet<AllowedHost>,

    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub brokers: BTreeMap<Name, BrokeredHost>,
}

impl Allowed {
    pub fn is_empty(&self) -> bool {
        self.hosts.is_empty() && self.brokers.is_empty()
    }

    // What the launch follows once the entry at `reference` has the content.
    pub fn under(&self, reference: PolicyReference) -> EgressPolicy {
        if self.public {
            EgressPolicy::Brokered(reference)
        } else {
            EgressPolicy::Restricted(reference)
        }
    }
}

impl Validate for Allowed {
    fn validate(&self) -> Result<()> {
        if self.is_empty() {
            return Err(Error::invalid(
                "allowed egress names at least one host or broker",
            ));
        }

        if self.public && !self.hosts.is_empty() {
            return Err(Error::invalid(
                "allowed egress names either hosts or `public`, which has all of them",
            ));
        }

        if self.hosts.len() > MAX_HOSTS {
            return Err(Error::invalid(format!(
                "a launch allows at most {MAX_HOSTS} hosts"
            )));
        }

        if self.brokers.len() > MAX_BROKERS {
            return Err(Error::invalid(format!(
                "a launch uses at most {MAX_BROKERS} brokers"
            )));
        }

        let distinct: BTreeSet<_> = self.brokers.values().collect();
        if distinct.len() != self.brokers.len() {
            return Err(Error::invalid(
                "two brokers with the same secret and host need only one name",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_brokers_read_a_port_a_header_or_both() -> Result {
        for (text, port, header) in [
            ("key@api.example.com", 443, CredentialHeader::Authorization),
            (
                "key@api.example.com:8443",
                8443,
                CredentialHeader::Authorization,
            ),
            (
                "key@api.example.com:x-api-key",
                443,
                CredentialHeader::ApiKey,
            ),
            (
                "key@api.example.com:8443:x-api-key",
                8443,
                CredentialHeader::ApiKey,
            ),
        ] {
            let broker: BrokeredHost = text.parse()?;
            assert_eq!((broker.port.get(), broker.header), (port, header));
            assert_eq!(broker.to_string(), text);
        }

        for text in [
            "api.example.com",
            "key@*.example.com",
            "key@api.example.com:cookie",
            "key@api.example.com:x-api-key:8443",
        ] {
            assert!(text.parse::<BrokeredHost>().is_err(), "{text}");
        }
        Ok(())
    }
}
