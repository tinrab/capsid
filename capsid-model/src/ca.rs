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

const MAX_PRINCIPALS: usize = 64;

const MAX_PRINCIPAL_BYTES: usize = 64;

// A leaf renews at half its lifetime, so a shorter one would renew more
// often than a few minutes.
const MIN_LIFETIME_MS: u64 = 10 * MINUTE_MS;

const MIN_MAX_LIFETIME_MS: u64 = HOUR_MS;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Kind {
        Tls = "tls",
        Ssh = "ssh",
    }
}

struct Lifetimes {
    default_ms: u64,

    max_ms: u64,

    // The highest maximum an authority may set.
    highest_ms: u64,
}

impl Kind {
    // SSH user certificates are for people, who sign again each working day.
    fn lifetimes(self) -> Lifetimes {
        match self {
            Self::Tls => Lifetimes {
                default_ms: DAY_MS,
                max_ms: 30 * DAY_MS,
                highest_ms: 365 * DAY_MS,
            },
            Self::Ssh => Lifetimes {
                default_ms: 8 * HOUR_MS,
                max_ms: DAY_MS,
                highest_ms: DAY_MS,
            },
        }
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Access {
        // Only the bundle of roots, to verify what the authority issued.
        Trust = "trust",
        Issue = "issue",
    }
}

// An authority that an instance's launch or a script may use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
fn validate_name(name: &str) -> Result<()> {
    validate_host(name.strip_prefix("*.").unwrap_or(name))
        .map_err(|error| Error::invalid(format!("{name} is not a DNS name")).with_source(error))
}

// Whether `domains` permit `name`: the name is a domain or under one, and a
// wildcard covers names under a domain or under a name below it.
fn permits(domains: &[String], name: &str) -> bool {
    let base = name.strip_prefix("*.").unwrap_or(name);
    domains.iter().any(|domain| {
        base == domain
            || base
                .strip_suffix(domain.as_str())
                .is_some_and(|prefix| prefix.ends_with('.'))
    })
}

fn validate_lifetimes(kind: Kind, default_ms: u64, max_ms: u64) -> Result<()> {
    let highest = kind.lifetimes().highest_ms;
    if !(MIN_MAX_LIFETIME_MS..=highest).contains(&max_ms) {
        return Err(Error::invalid(format!(
            "a {kind} authority's maximum lifetime is from an hour to {} hours",
            highest / HOUR_MS
        )));
    }

    if !(MIN_LIFETIME_MS..=max_ms).contains(&default_ms) {
        return Err(Error::invalid(
            "an authority's default lifetime is from 10 minutes to its maximum",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AuthoritySpec {
    pub name: Name,

    #[serde(default = "tls")]
    pub kind: Kind,

    // The names the root may certify, fixed in its name constraints; for
    // SSH, the host names it may certify.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub domains: Vec<String>,

    // The users an SSH authority may certify; an empty list allows none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub principals: Vec<String>,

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
        let fewest = match self.kind {
            Kind::Tls if !self.principals.is_empty() => {
                return Err(Error::invalid("only an SSH authority has principals"));
            }
            Kind::Tls => 1,
            Kind::Ssh => 0,
        };
        if self.domains.len() < fewest || self.domains.len() > MAX_DOMAINS {
            return Err(Error::invalid(format!(
                "a {} authority has {fewest} to {MAX_DOMAINS} domains",
                self.kind
            )));
        }

        validate_principals(&self.principals)?;

        let mut seen = BTreeSet::new();
        for domain in &self.domains {
            validate_host(domain)?;
            if !seen.insert(domain) {
                return Err(Error::invalid("an authority's domains must be unique"));
            }
        }

        let (default, max) = self.lifetimes();
        validate_lifetimes(self.kind, default, max)
    }
}

impl AuthoritySpec {
    pub fn lifetimes(&self) -> (u64, u64) {
        let defaults = self.kind.lifetimes();
        let max = self.max_lifetime_ms.unwrap_or(defaults.max_ms);
        let default = self
            .default_lifetime_ms
            .unwrap_or_else(|| defaults.default_ms.min(max));
        (default, max)
    }
}

fn validate_principals(principals: &[String]) -> Result<()> {
    if principals.len() > MAX_PRINCIPALS {
        return Err(Error::invalid(format!(
            "an SSH authority has at most {MAX_PRINCIPALS} principals"
        )));
    }

    for principal in principals {
        if principal.is_empty()
            || principal.len() > MAX_PRINCIPAL_BYTES
            || principal
                .chars()
                .any(|char| char.is_whitespace() || char.is_control() || char == ',')
        {
            return Err(Error::invalid(
                "a principal is 1 to 64 bytes without spaces or commas",
            ));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AuthorityUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_lifetime_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lifetime_ms: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principals: Option<Vec<String>>,
}

// One root of an authority: a certificate in PEM, or for SSH a public key
// as an `authorized_keys` line, which doesn't expire. A root that a rotation
// replaced stays trusted until the last leaf it could have signed expires.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Root {
    pub number: u32,

    pub certificate: String,

    pub created_at: UnixMillis,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trusted_until: Option<UnixMillis>,
}

impl Root {
    fn trusted(&self, now: UnixMillis) -> bool {
        [self.trusted_until, self.expires_at]
            .into_iter()
            .flatten()
            .all(|until| now < until)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Authority {
    pub id: AuthorityId,

    pub project: ProjectId,

    pub name: Name,

    pub kind: Kind,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub domains: Vec<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub principals: Vec<String>,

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
        self.trusted_roots(now)
            .map(|root| root.certificate.as_str())
            .collect()
    }

    pub fn trusted_roots(&self, now: UnixMillis) -> impl Iterator<Item = &Root> {
        self.roots.iter().filter(move |root| root.trusted(now))
    }

    // The roots no longer trusted at `now`, which a rotation may drop.
    pub fn retire(&mut self, now: UnixMillis) {
        let newest = self.roots.first().map(|root| root.number);
        self.roots
            .retain(|root| Some(root.number) == newest || root.trusted(now));
    }

    // The lifetime of a certificate that asks for `requested_seconds`.
    pub fn lifetime(&self, requested_seconds: Option<u32>) -> Result<u64> {
        let lifetime = requested_seconds.map_or(self.default_lifetime_ms, |seconds| {
            u64::from(seconds) * SECOND_MS
        });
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

    // The users of an SSH certificate, each one the authority allows.
    pub fn check_principals(&self, principals: &[String]) -> Result<()> {
        if principals.is_empty() || principals.len() > MAX_PRINCIPALS {
            return Err(Error::invalid(format!(
                "an SSH certificate names 1 to {MAX_PRINCIPALS} principals"
            )));
        }

        for principal in principals {
            if !self.principals.contains(principal) {
                return Err(Error::denied(format!(
                    "authority {} doesn't certify principal {principal}",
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
        validate_lifetimes(self.kind, default, max)?;
        if let Some(principals) = &update.principals {
            if self.kind != Kind::Ssh {
                return Err(Error::invalid("only an SSH authority has principals"));
            }

            validate_principals(principals)?;
            self.principals.clone_from(principals);
        }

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

// What an SSH certificate's key is: a user's, or a host's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CertificateKind {
    User,
    Host,
}

// A public key to certify, as an `authorized_keys` line: a user's with the
// principals it logs in as, or a host's with its DNS names.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SignRequest {
    pub public_key: String,

    pub principals: Vec<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifetime_seconds: Option<u32>,
}

// An SSH certificate as a line for `<key>-cert.pub`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Signed {
    pub certificate: String,

    pub expires_at_ms: u64,
}

// The roots that verify an authority's certificates: PEM for TLS, and
// `authorized_keys` lines for SSH.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
            principals: Vec::new(),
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
