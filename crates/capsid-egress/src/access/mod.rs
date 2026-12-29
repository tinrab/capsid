mod permission;
mod route;
mod via;

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
};

use capsid_core::{
    Failure, range,
    units::{HOUR_MS, MINUTE_MS},
};
use capsid_model::{
    NAME, PolicyReference, RequestId, Validate,
    egress::{
        AllowedHost, MAX_BROKERS,
        host::{self, Hostname},
    },
};
use hyper::{Uri, header::HeaderValue};
pub use permission::{DestinationPattern, Operation, Permission, Permissions};
pub use route::BrokerRoute;
use serde::{Deserialize, Serialize};
pub use via::{Login, Via};

use crate::error::{Error, Result};

const MAX_CONCURRENT: u16 = 64;

const MAX_REQUESTS: u64 = 1_000_000;

const MAX_BYTES: u64 = 1 << 40;

const MAX_LIFETIME_MS: u64 = HOUR_MS;

const DEFAULT_IDLE_MS: u64 = 5 * MINUTE_MS;

const MAX_PERMISSIONS: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Destination {
    pub host: Hostname,

    pub port: NonZeroU16,
}

impl Destination {
    pub fn authority(value: &str, default: Option<NonZeroU16>) -> Result<Self> {
        let (host, port) = match value.split_once(':') {
            Some((host, port)) => (host, host::port(port)?),
            None => (
                value,
                default.ok_or_else(|| Error::invalid("explicit port required"))?,
            ),
        };
        Ok(Self {
            host: Hostname::create(host)?,
            port,
        })
    }

    pub(crate) fn http_target(target: &str, host: &str) -> Result<Self> {
        let uri: Uri = target
            .parse()
            .map_err(|error| Error::invalid("invalid HTTP target").with_source(error))?;
        if uri.scheme_str() != Some("http") || target.contains('#') {
            return Err(Error::invalid(
                "forward proxy requires an absolute HTTP target",
            ));
        }

        let default = NonZeroU16::new(80);
        let destination = Self::authority(
            uri.authority()
                .ok_or_else(|| Error::invalid("missing HTTP authority"))?
                .as_str(),
            default,
        )?;
        if Self::authority(host, default)? != destination {
            return Err(Error::invalid("conflicting HTTP authorities"));
        }
        Ok(destination)
    }

    // What the `Host` header of a request to it says.
    pub(crate) fn host_header(&self) -> Result<HeaderValue> {
        HeaderValue::from_str(&format!("{}:{}", self.host, self.port)).map_err(|error| {
            Error::internal("a destination does not fit a Host header").with_source(error)
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutRequest {
    pub request_id: RequestId,

    pub expected: Option<PolicyReference>,

    pub definition: Definition,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub request_id: RequestId,

    pub reference: PolicyReference,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "spec",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Definition {
    Policy(Policy),

    Broker(BrokerRoute),
}

// The model's `Valid` holds a definition, so its error crosses as a failure
// that keeps the egress error's category and message.
impl Validate for Definition {
    fn validate(&self) -> capsid_model::Result<()> {
        match self {
            Self::Policy(policy) => policy.validate(),
            Self::Broker(route) => route.validate(),
        }
        .map_err(|error| capsid_model::Error::Failure(Failure::wrap(error)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    // `None` for what the leader made for launches that name their hosts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,

    pub reference: PolicyReference,

    pub definition: Definition,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub concurrent: u16,

    pub requests: u64,

    pub bytes: u64,

    pub lifetime_ms: u64,

    pub idle_ms: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            concurrent: MAX_CONCURRENT,
            requests: MAX_REQUESTS,
            bytes: MAX_BYTES,
            lifetime_ms: MAX_LIFETIME_MS,
            idle_ms: DEFAULT_IDLE_MS,
        }
    }
}

impl Limits {
    pub fn validate(&self) -> Result<()> {
        range::check("concurrent", self.concurrent, 1..=MAX_CONCURRENT)?;
        range::check("requests", self.requests, 1..=MAX_REQUESTS)?;
        range::check("bytes", self.bytes, 1..=MAX_BYTES)?;
        range::check("lifetime_ms", self.lifetime_ms, 1..=MAX_LIFETIME_MS)?;
        range::check("idle_ms", self.idle_ms, 1..=MAX_LIFETIME_MS)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub permissions: Permissions,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub via: Option<Via>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub brokers: BTreeMap<String, PolicyReference>,

    #[serde(default)]
    pub limits: Limits,
}

impl Policy {
    // Only these hosts, over HTTPS and plain HTTP, and these broker routes.
    pub fn of<'a>(
        hosts: impl IntoIterator<Item = &'a AllowedHost>,
        brokers: BTreeMap<String, PolicyReference>,
    ) -> Self {
        let permissions = hosts
            .into_iter()
            .flat_map(|allowed| {
                Operation::ALL.iter().map(|operation| Permission {
                    destination: DestinationPattern {
                        host: allowed.host.clone(),
                        port: allowed.port,
                    },
                    operation: *operation,
                })
            })
            .collect();
        Self {
            permissions: Permissions::Only(permissions),
            via: None,
            brokers,
            limits: Limits::default(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        self.limits.validate()?;
        if self.brokers.len() > MAX_BROKERS {
            return Err(Error::invalid(
                "too many broker routes in restricted policy",
            ));
        }

        let mut references = BTreeSet::new();
        for (name, reference) in &self.brokers {
            NAME.validate(name)?;
            if !reference.is_valid() || !references.insert((reference.id, reference.revision)) {
                return Err(Error::invalid("invalid or aliased broker revision"));
            }
        }

        if let Permissions::Only(permissions) = &self.permissions {
            if permissions.len() > MAX_PERMISSIONS {
                return Err(Error::invalid("too many restricted destinations"));
            }

            if has_duplicates(permissions) {
                return Err(Error::invalid(
                    "duplicate restricted destination permission",
                ));
            }
        }

        if let Some(login) = self.login() {
            login.validate()?;
        }
        Ok(())
    }

    pub fn permits(&self, destination: &Destination, operation: Operation) -> bool {
        self.permissions.cover(destination, operation)
    }

    pub fn login(&self) -> Option<&Login> {
        self.via.as_ref()?.login.as_ref()
    }
}

fn has_duplicates<T: Ord>(values: &[T]) -> bool {
    values.iter().collect::<BTreeSet<_>>().len() != values.len()
}

#[cfg(test)]
mod tests;
