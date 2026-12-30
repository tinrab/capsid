use std::{net::IpAddr, num::NonZeroU16};

use capsid_core::string_newtype;

use crate::error::{Error, Result};

const MAX_HOSTNAME_BYTES: usize = 253;

const MAX_LABEL_BYTES: usize = 63;

string_newtype! {
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct Hostname(String);
    error = Error;
}

impl Hostname {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let mut value = value.into();
        if value.len() > MAX_HOSTNAME_BYTES || !value.is_ascii() || !value.contains('.') {
            return Err(Error::invalid(
                "expected an exact ASCII DNS hostname with a dot in it",
            ));
        }

        for label in value.split('.') {
            if label.is_empty()
                || label.len() > MAX_LABEL_BYTES
                || !label.as_bytes()[0].is_ascii_alphanumeric()
                || !label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
                || !label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            {
                return Err(Error::invalid("invalid DNS hostname label"));
            }
        }

        // Numeric final labels admit noncanonical IPv4 spellings in URL parsers.
        if value
            .rsplit('.')
            .next()
            .is_none_or(|label| !label.as_bytes()[0].is_ascii_alphabetic())
            || value.parse::<IpAddr>().is_ok()
        {
            return Err(Error::invalid("IP destinations are not hostname policies"));
        }

        value.make_ascii_lowercase();
        Ok(Self(value))
    }
}

string_newtype! {
    // A host name, or `*.` and a name for every host below it.
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    pub struct HostPattern(String);
    error = Error;
}

impl HostPattern {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        Ok(Self(match value.strip_prefix("*.") {
            Some(parent) => format!("*.{}", Hostname::create(parent)?),
            None => Hostname::create(value)?.into(),
        }))
    }

    pub fn covers(&self, host: &Hostname) -> bool {
        match self.0.strip_prefix('*') {
            Some(suffix) => host.as_str().ends_with(suffix),
            None => self.0 == host.as_str(),
        }
    }

    // Whether it includes every host that `other` does.
    pub fn includes(&self, other: &Self) -> bool {
        match self.0.strip_prefix('*') {
            Some(suffix) => other.0.ends_with(suffix),
            None => self.0 == other.0,
        }
    }

    // The one host that it stands for, if it isn't a pattern.
    pub fn exact(&self) -> Option<&str> {
        (!self.0.starts_with('*')).then_some(self.0.as_str())
    }
}

impl From<Hostname> for HostPattern {
    fn from(host: Hostname) -> Self {
        Self(host.into())
    }
}

pub fn port(value: &str) -> Result<NonZeroU16> {
    let port: NonZeroU16 = value
        .parse()
        .map_err(|error| Error::invalid("invalid destination port").with_source(error))?;
    if port.to_string() != value {
        return Err(Error::invalid("destination port must be canonical decimal"));
    }
    Ok(port)
}
