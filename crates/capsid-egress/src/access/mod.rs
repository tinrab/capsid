mod edit;
mod reach;
mod rule;
mod via;

use std::{collections::BTreeMap, num::NonZeroU16};

use capsid_core::{
    Failure, is_default, range,
    units::{DAY_MS, HOUR_MS},
};
use capsid_model::{
    EgressId, PolicyReference, PolicyUse, RequestId, SecretId, SecretName, Validate,
    egress::{Allowed, AllowedHost, HTTPS_PORT, MAX_HOSTS, MAX_SECRETS, host::Hostname},
};
use hyper::http::uri::Authority;
pub use reach::Reach;
pub use rule::SecretRule;
pub(crate) use rule::{Request, overrides_target};
use serde::{Deserialize, Serialize};
pub use via::{Login, Via};

use crate::error::{Error, Result};

const MAX_CONCURRENT: u16 = 512;

const DEFAULT_CONCURRENT: u16 = 256;

const DEFAULT_IDLE_MS: u64 = HOUR_MS;

const MAX_LIFETIME_MS: u64 = 30 * DAY_MS;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Destination {
    pub host: Hostname,

    pub port: NonZeroU16,
}

impl Destination {
    // Whether the `Host` or `:authority` of a request over TLS names it.
    pub(crate) fn is_named_by(&self, authority: &str) -> bool {
        let Ok(authority) = authority.parse::<Authority>() else {
            return false;
        };
        !authority.as_str().contains('@')
            && authority.host().eq_ignore_ascii_case(self.host.as_str())
            && authority.port_u16().unwrap_or(HTTPS_PORT.get()) == self.port.get()
    }

    // How requests over TLS name it.
    pub(crate) fn authority(&self) -> String {
        if self.port == HTTPS_PORT {
            self.host.to_string()
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutRequest {
    pub request_id: RequestId,

    pub expected: Option<PolicyReference>,

    pub policy: Policy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub request_id: RequestId,

    pub reference: PolicyReference,
}

// One revision of a policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    // `None` for what the leader made for launches that name their hosts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,

    pub reference: PolicyReference,

    pub policy: Policy,

    // The secrets that the policy names.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secrets: BTreeMap<SecretName, SecretId>,
}

impl Entry {
    pub fn id(&self) -> EgressId {
        self.reference.id
    }

    pub fn in_use(&self) -> PolicyUse {
        PolicyUse {
            id: self.reference.id,
            public: self.policy.reach == Reach::Public,
        }
    }
}

// What bounds one instance. Requests and bytes count over all its attempts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requests: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,

    // Connections at a time; one more waits for a place.
    pub concurrent: u16,

    // How long one connection may last.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lifetime_ms: Option<u64>,

    // How long one connection may be silent.
    pub idle_ms: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            requests: None,
            bytes: None,
            concurrent: DEFAULT_CONCURRENT,
            lifetime_ms: None,
            idle_ms: DEFAULT_IDLE_MS,
        }
    }
}

impl Limits {
    // Whether the leader hands out what they allow in portions.
    pub fn are_counted(&self) -> bool {
        self.requests.is_some() || self.bytes.is_some()
    }

    fn validate(&self) -> Result<()> {
        range::check("concurrent", self.concurrent, 1..=MAX_CONCURRENT)?;
        range::check("idle_ms", self.idle_ms, 1..=DAY_MS)?;
        if let Some(lifetime) = self.lifetime_ms {
            range::check("lifetime_ms", lifetime, 1..=MAX_LIFETIME_MS)?;
        }

        for (name, limit) in [("requests", self.requests), ("bytes", self.bytes)] {
            if let Some(limit) = limit {
                range::check(name, limit, 1..=i64::MAX.unsigned_abs())?;
            }
        }
        Ok(())
    }

    fn cover(&self, other: &Self) -> bool {
        let covers = |own: Option<u64>, other: Option<u64>| match (own, other) {
            (None, _) => true,
            (Some(own), Some(other)) => other <= own,
            (Some(_), None) => false,
        };
        covers(self.requests, other.requests) && covers(self.bytes, other.bytes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub reach: Reach,

    // The hosts at which requests get a secret, which are reached too.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<SecretRule>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub via: Option<Via>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub limits: Limits,
}

impl From<&Allowed> for Policy {
    fn from(allowed: &Allowed) -> Self {
        Self {
            reach: if allowed.public {
                Reach::Public
            } else {
                Reach::Only(allowed.hosts.clone())
            },
            secrets: allowed.secrets.iter().map(SecretRule::from).collect(),
            via: None,
            limits: Limits::default(),
        }
    }
}

// How a connection to a destination goes on, with all of the policy that decides
// it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Route<'a> {
    // As it is, from the program to the host.
    Through(Option<&'a Via>),

    // Through the gateway's own TLS, which adds the secrets of these rules.
    WithSecret(Vec<&'a SecretRule>),
}

impl Policy {
    pub fn public() -> Self {
        Self::reaching(Reach::Public)
    }

    pub fn closed() -> Self {
        Self::reaching(Reach::Only(Default::default()))
    }

    fn reaching(reach: Reach) -> Self {
        Self {
            reach,
            secrets: Vec::new(),
            via: None,
            limits: Limits::default(),
        }
    }

    pub(crate) fn rules_at(&self, destination: &Destination) -> impl Iterator<Item = &SecretRule> {
        self.secrets.iter().filter(|rule| rule.is_at(destination))
    }

    // `None` if it doesn't reach the destination.
    pub(crate) fn route(&self, destination: &Destination) -> Option<Route<'_>> {
        let rules: Vec<_> = self.rules_at(destination).collect();
        if !rules.is_empty() {
            return Some(Route::WithSecret(rules));
        }

        self.reach
            .covers(destination)
            .then_some(Route::Through(self.via.as_ref()))
    }

    // Whether any port of the host is reached through the gateway.
    pub(crate) fn carries(&self, host: &Hostname) -> bool {
        self.secrets.iter().any(|rule| rule.host == *host)
            || match &self.reach {
                Reach::Public => false,
                Reach::Any => true,
                Reach::Only(hosts) => hosts.iter().any(|allowed| allowed.host.covers(host)),
            }
    }

    // The hosts that it names in full, in an order that doesn't change.
    pub(crate) fn named_hosts(&self) -> impl Iterator<Item = &str> {
        let hosts = match &self.reach {
            Reach::Only(hosts) => Some(hosts.iter()),
            Reach::Public | Reach::Any => None,
        };
        hosts
            .into_iter()
            .flatten()
            .filter_map(|allowed: &AllowedHost| allowed.host.exact())
            .chain(self.secrets.iter().map(|rule| rule.host.as_str()))
    }

    // The rules whose secrets a request to `destination` gets: for each header
    // the most specific one that covers it.
    pub(crate) fn rules_for(
        &self,
        destination: &Destination,
        request: Request<'_>,
    ) -> Vec<&SecretRule> {
        let mut chosen = BTreeMap::new();
        for rule in self
            .rules_at(destination)
            .filter(|rule| rule.covers(request))
        {
            let best = chosen.entry(rule.form.header()).or_insert(rule);
            if rule.specificity() > best.specificity() {
                *best = rule;
            }
        }
        chosen.into_values().collect()
    }

    pub fn secret_names(&self) -> impl Iterator<Item = &SecretName> {
        self.secrets
            .iter()
            .map(|rule| &rule.secret)
            .chain(self.login().map(|login| &login.secret))
    }

    fn login(&self) -> Option<&Login> {
        self.via.as_ref()?.login.as_ref()
    }

    // Whether a sandbox under it may give `other` to one that it starts. One that
    // reaches everything may name any proxy, but no login that it doesn't have.
    pub fn covers(&self, other: &Self) -> bool {
        self.reach.includes(&other.reach)
            && other
                .secrets
                .iter()
                .all(|rule| self.secrets.iter().any(|own| own.includes(rule)))
            && (self.via == other.via || self.reach == Reach::Public && other.login().is_none())
            && self.limits.cover(&other.limits)
    }
}

// The model's `Valid` holds a policy, so its error crosses as a failure that
// keeps the egress error's category and message.
impl Validate for Policy {
    fn validate(&self) -> capsid_model::Result<()> {
        let check = || {
            self.limits.validate()?;
            if let Reach::Only(hosts) = &self.reach
                && hosts.len() > MAX_HOSTS
            {
                return Err(Error::invalid(format!(
                    "a policy names at most {MAX_HOSTS} hosts"
                )));
            }

            if self.secrets.len() > MAX_SECRETS {
                return Err(Error::invalid(format!(
                    "a policy has at most {MAX_SECRETS} rules for secrets"
                )));
            }

            for (index, rule) in self.secrets.iter().enumerate() {
                rule.validate()?;
                if self.secrets[..index].iter().any(|other| {
                    other.host == rule.host
                        && other.port == rule.port
                        && other.form.header() == rule.form.header()
                        && other.methods == rule.methods
                        && other.paths == rule.paths
                }) {
                    return Err(Error::invalid(format!(
                        "two rules at {} put a secret into the same header of the same requests",
                        rule.host
                    )));
                }
            }

            if let Some(via) = &self.via {
                if self.reach == Reach::Public {
                    return Err(Error::invalid(
                        "a policy that reaches everything directly has no proxy; `any` goes through one",
                    ));
                }

                via.validate()?;
            }
            Ok(())
        };
        check().map_err(|error: Error| capsid_model::Error::Failure(Failure::wrap(error)))
    }
}

#[cfg(test)]
mod tests;
