use std::{collections::BTreeSet, str::FromStr};

use capsid_core::{
    len_u64, named_enum,
    units::{DAY_MS, HOUR_MS, KIB, MINUTE_MS, SECOND_MS},
};
use capsid_protocol::identity::Delivery;
use serde::{Deserialize, Serialize};

use crate::{
    AuthorityId, Name, ProjectId, Validate,
    edge::validate_host,
    error::{Error, Result},
    time::UnixMillis,
};

// Authorities of one project; they hold no capacity, so a fixed cap is
// enough.
pub const MAX_AUTHORITIES: u64 = 64;

const MAX_DOMAINS: usize = 16;

const MAX_NAMES: usize = 32;

const MAX_BINDINGS: usize = 16;

const MAX_CSR_BYTES: u64 = 16 * KIB;

const DEFAULT_LIFETIME_MS: u64 = DAY_MS;

const DEFAULT_MAX_LIFETIME_MS: u64 = 30 * DAY_MS;

// A leaf renews at half its lifetime, so a shorter one would renew more
// often than a few minutes.
const MIN_LIFETIME_MS: u64 = 10 * MINUTE_MS;

const MIN_MAX_LIFETIME_MS: u64 = HOUR_MS;

const MAX_MAX_LIFETIME_MS: u64 = 365 * DAY_MS;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    pub enum Kind {
        Tls = "tls",
        Ssh = "ssh",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    pub enum Access {
        // Only the bundle of roots, to verify what the authority issued.
        Trust = "trust",
        Issue = "issue",
    }
}

// An authority that an instance's launch or a script may use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub name: Name,

    #[serde(default = "issue_access")]
    pub access: Access,
}

fn issue_access() -> Access {
    Access::Issue
}

impl FromStr for Binding {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (name, access) = match value.split_once(':') {
            None => (value, Access::Issue),
            Some((name, access)) => (
                name,
                Access::from_name(access).ok_or_else(|| {
                    Error::invalid("certificate authority access must be issue or trust")
                })?,
            ),
        };
        Ok(Self {
            name: name.parse()?,
            access,
        })
    }
}

impl Binding {
    pub fn validate_all<'a>(bindings: impl ExactSizeIterator<Item = &'a Self>) -> Result<()> {
        if bindings.len() > MAX_BINDINGS {
            return Err(Error::invalid(format!(
                "at most {MAX_BINDINGS} certificate authorities may be bound"
            )));
        }

        let mut seen = BTreeSet::new();
        for binding in bindings {
            if !seen.insert(binding.name.as_str()) {
                return Err(Error::invalid("duplicate certificate authority binding"));
            }
        }
        Ok(())
    }
}

// A DNS name for a leaf: a host name, or `*.` and one.
pub fn validate_name(name: &str) -> Result<()> {
    validate_host(name.strip_prefix("*.").unwrap_or(name))
        .map_err(|error| Error::invalid(format!("{name} is not a DNS name")).with_source(error))
}

// Whether `domains` permit `name`: the name is a domain or under one, and a
// wildcard covers names under a domain or under a name below it.
pub fn permits(domains: &[String], name: &str) -> bool {
    let base = name.strip_prefix("*.").unwrap_or(name);
    domains.iter().any(|domain| {
        base == domain
            || base
                .strip_suffix(domain.as_str())
                .is_some_and(|prefix| prefix.ends_with('.'))
    })
}

fn validate_lifetimes(default_ms: u64, max_ms: u64) -> Result<()> {
    if !(MIN_MAX_LIFETIME_MS..=MAX_MAX_LIFETIME_MS).contains(&max_ms) {
        return Err(Error::invalid(
            "an authority's maximum lifetime is from an hour to a year",
        ));
    }

    if !(MIN_LIFETIME_MS..=max_ms).contains(&default_ms) {
        return Err(Error::invalid(
            "an authority's default lifetime is from 10 minutes to its maximum",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthoritySpec {
    pub name: Name,

    #[serde(default = "tls")]
    pub kind: Kind,

    // The names the root may certify, fixed in its name constraints.
    pub domains: Vec<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_lifetime_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lifetime_ms: Option<u64>,
}

fn tls() -> Kind {
    Kind::Tls
}

impl Validate for AuthoritySpec {
    fn validate(&self) -> Result<()> {
        if self.kind == Kind::Ssh {
            return Err(Error::unsupported(
                "SSH certificate authorities are not available yet",
            ));
        }

        if self.domains.is_empty() || self.domains.len() > MAX_DOMAINS {
            return Err(Error::invalid(format!(
                "an authority has 1 to {MAX_DOMAINS} domains"
            )));
        }

        let mut seen = BTreeSet::new();
        for domain in &self.domains {
            validate_host(domain)?;
            if !seen.insert(domain) {
                return Err(Error::invalid("an authority's domains must be unique"));
            }
        }
        validate_lifetimes(
            self.default_lifetime_ms.unwrap_or(DEFAULT_LIFETIME_MS),
            self.max_lifetime_ms.unwrap_or(DEFAULT_MAX_LIFETIME_MS),
        )
    }
}

impl AuthoritySpec {
    pub fn lifetimes(&self) -> (u64, u64) {
        let max = self.max_lifetime_ms.unwrap_or(DEFAULT_MAX_LIFETIME_MS);
        let default = self.default_lifetime_ms.unwrap_or(DEFAULT_LIFETIME_MS);
        (default.min(max), max)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorityUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_lifetime_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lifetime_ms: Option<u64>,
}

// One root of an authority. A root that a rotation replaced stays trusted
// until the last leaf it could have signed expires.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Root {
    pub number: u32,

    pub certificate: String,

    pub created_at: UnixMillis,

    pub expires_at: UnixMillis,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trusted_until: Option<UnixMillis>,
}

impl Root {
    fn trusted(&self, now: UnixMillis) -> bool {
        self.trusted_until.is_none_or(|until| now < until) && now < self.expires_at
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Authority {
    pub id: AuthorityId,

    pub project: ProjectId,

    pub name: Name,

    pub kind: Kind,

    pub domains: Vec<String>,

    pub default_lifetime_ms: u64,

    pub max_lifetime_ms: u64,

    // The newest first; it signs every new leaf.
    pub roots: Vec<Root>,

    pub created_at: UnixMillis,

    pub rotated_at: UnixMillis,
}

impl Authority {
    pub fn root(&self) -> Result<&Root> {
        self.roots
            .first()
            .ok_or_else(|| Error::internal("a certificate authority has no root"))
    }

    // The roots that verify what the authority may still have issued, in
    // PEM, the newest first.
    pub fn bundle(&self, now: UnixMillis) -> String {
        self.roots
            .iter()
            .filter(|root| root.trusted(now))
            .map(|root| root.certificate.as_str())
            .collect()
    }

    // The roots no longer trusted at `now`, which a rotation may drop.
    pub fn retire(&mut self, now: UnixMillis) {
        let newest = self.roots.first().map(|root| root.number);
        self.roots
            .retain(|root| Some(root.number) == newest || root.trusted(now));
    }

    // The lifetime of a leaf that asks for `requested`.
    pub fn lifetime(&self, requested: Option<u64>) -> Result<u64> {
        let lifetime = requested.unwrap_or(self.default_lifetime_ms);
        if !(MIN_LIFETIME_MS..=self.max_lifetime_ms).contains(&lifetime) {
            return Err(Error::invalid(format!(
                "a certificate of {} lives from 10 minutes to {} seconds",
                self.name,
                self.max_lifetime_ms / SECOND_MS
            )));
        }
        Ok(lifetime)
    }

    // The names of a leaf, each one the authority's domains permit.
    pub fn check_names(&self, names: &[String]) -> Result<()> {
        if names.is_empty() || names.len() > MAX_NAMES {
            return Err(Error::invalid(format!(
                "a certificate names 1 to {MAX_NAMES} DNS names"
            )));
        }

        for name in names {
            validate_name(name)?;
            if !permits(&self.domains, name) {
                return Err(Error::denied(format!(
                    "{name} is outside the domains of authority {}",
                    self.name
                )));
            }
        }
        Ok(())
    }

    pub fn apply(&mut self, update: &AuthorityUpdate) -> Result<()> {
        let max = update.max_lifetime_ms.unwrap_or(self.max_lifetime_ms);
        let default = update
            .default_lifetime_ms
            .unwrap_or_else(|| self.default_lifetime_ms.min(max));
        validate_lifetimes(default, max)?;
        self.default_lifetime_ms = default;
        self.max_lifetime_ms = max;
        Ok(())
    }
}

// The DNS names of the certificate files a launch asks for.
pub fn validate_delivery(delivery: &Delivery) -> Result<()> {
    for file in &delivery.certificates {
        file.ca.parse::<Name>()?;
        for name in &file.names {
            validate_name(name)?;
        }
    }
    Ok(())
}

// The roots that verify an authority's certificates, in PEM.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bundle {
    pub bundle: String,
}

pub fn validate_csr(csr: &str) -> Result<()> {
    if len_u64(csr.len()) > MAX_CSR_BYTES {
        return Err(Error::invalid(
            "a certificate signing request is at most 16 KiB",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn domains() -> Vec<String> {
        vec!["internal.acme.example".to_owned()]
    }

    #[test]
    fn test_names_under_a_domain_or_its_wildcards_are_permitted() {
        for name in [
            "internal.acme.example",
            "api.internal.acme.example",
            "*.internal.acme.example",
            "*.db.internal.acme.example",
        ] {
            assert!(permits(&domains(), name), "{name}");
        }
        for name in [
            "acme.example",
            "badinternal.acme.example",
            "internal.acme.example.evil",
            "*.acme.example",
        ] {
            assert!(!permits(&domains(), name), "{name}");
        }
    }

    #[test]
    fn test_bindings_parse_with_their_access() -> Result<()> {
        assert_eq!("internal".parse::<Binding>()?.access, Access::Issue);
        assert_eq!("internal:trust".parse::<Binding>()?.access, Access::Trust);
        assert!("internal:sign".parse::<Binding>().is_err());
        Ok(())
    }

    #[test]
    fn test_lifetimes_stay_within_the_bounds() -> Result<()> {
        let name: Name = "internal".parse()?;
        let spec = |default, max| AuthoritySpec {
            name: name.clone(),
            kind: Kind::Tls,
            domains: domains(),
            default_lifetime_ms: default,
            max_lifetime_ms: max,
        };
        assert!(spec(None, None).validate().is_ok());
        assert!(spec(Some(HOUR_MS), Some(HOUR_MS)).validate().is_ok());
        assert!(spec(Some(2 * HOUR_MS), Some(HOUR_MS)).validate().is_err());
        assert!(spec(None, Some(MINUTE_MS)).validate().is_err());
        assert!(spec(None, Some(400 * DAY_MS)).validate().is_err());
        Ok(())
    }
}
