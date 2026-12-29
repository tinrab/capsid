mod allowed;
pub mod host;

use std::{fmt, num::NonZeroU64, str::FromStr};

pub use allowed::{Allowed, AllowedHost, BrokeredHost, CredentialHeader, MAX_BROKERS};
use serde::{Deserialize, Serialize};

use crate::{
    EgressId, Name, Validate,
    error::{Error, Result},
    revision,
};

// What a grant, or one of its broker routes, has used.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "EgressUsage"))]
#[serde(deny_unknown_fields)]
pub struct Usage {
    pub requests: u64,

    pub bytes: u64,

    pub active: u16,
}

// What a grant, or one of its broker routes, still allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "EgressAllowance"))]
#[serde(deny_unknown_fields)]
pub struct Allowance {
    pub concurrent: u16,

    pub requests: u64,

    pub bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PolicyReference {
    pub id: EgressId,

    pub revision: NonZeroU64,
}

impl fmt::Display for PolicyReference {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}:{}", self.id, self.revision)
    }
}

impl FromStr for PolicyReference {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (id, revision) = revision::parse(value, "egress policy")?;
        Ok(Self {
            id: EgressId::from_uuid(id),
            revision,
        })
    }
}

impl PolicyReference {
    pub fn is_valid(&self) -> bool {
        revision::is_valid(self.id.as_uuid(), self.revision)
    }
}

// An egress entry named by its name, or by `ID:REVISION` for one revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EgressSelector {
    Name(Name),

    Revision(PolicyReference),
}

impl FromStr for EgressSelector {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value.contains(':') {
            return Ok(Self::Revision(value.parse()?));
        }
        Ok(Self::Name(value.parse()?))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum EgressPolicy {
    #[default]
    None,

    Public,

    Restricted(PolicyReference),

    Brokered(PolicyReference),
}

impl EgressPolicy {
    pub fn policy(&self) -> Option<PolicyReference> {
        match self {
            Self::None | Self::Public => None,
            Self::Restricted(reference) | Self::Brokered(reference) => Some(*reference),
        }
    }

    pub fn public(&self) -> bool {
        matches!(self, Self::Public | Self::Brokered(_))
    }

    pub fn permits_child(&self, child: &Self) -> bool {
        match child {
            Self::None => true,
            Self::Public => self.public(),
            Self::Restricted(reference) => self.policy() == Some(*reference),
            Self::Brokered(_) => child == self,
        }
    }

    pub fn covers(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Public, _) | (_, Self::None) | (Self::Brokered(_), Self::Public) => true,
            (Self::Restricted(caller), Self::Restricted(backend))
            | (Self::Brokered(caller), Self::Restricted(backend) | Self::Brokered(backend)) => {
                caller == backend
            }
            _ => false,
        }
    }
}

// The form `FromStr` reads.
impl fmt::Display for EgressPolicy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => formatter.write_str("none"),
            Self::Public => formatter.write_str("public"),
            Self::Restricted(reference) => write!(formatter, "restricted:{reference}"),
            Self::Brokered(reference) => write!(formatter, "brokered:{reference}"),
        }
    }
}

impl FromStr for EgressPolicy {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        const EXPECTED: &str =
            "egress must be public, none, restricted:UUID:REVISION, or brokered:UUID:REVISION";
        match value {
            "none" => Ok(Self::None),
            "public" => Ok(Self::Public),
            _ => {
                let (policy, reference) = value
                    .split_once(':')
                    .ok_or_else(|| Error::invalid(EXPECTED))?;
                let reference = reference
                    .parse()
                    .map_err(|error| Error::PolicyReference(Box::new(error)))?;
                match policy {
                    "restricted" => Ok(Self::Restricted(reference)),
                    "brokered" => Ok(Self::Brokered(reference)),
                    _ => Err(Error::invalid(EXPECTED)),
                }
            }
        }
    }
}

// What a launch may reach. For what it allows itself, the leader puts a policy
// of the project in its place when it accepts the launch.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Egress {
    #[default]
    None,

    Public,

    Restricted(PolicyReference),

    Brokered(PolicyReference),

    Allow(Allowed),
}

impl From<EgressPolicy> for Egress {
    fn from(policy: EgressPolicy) -> Self {
        match policy {
            EgressPolicy::None => Self::None,
            EgressPolicy::Public => Self::Public,
            EgressPolicy::Restricted(reference) => Self::Restricted(reference),
            EgressPolicy::Brokered(reference) => Self::Brokered(reference),
        }
    }
}

impl Egress {
    // The policy, once the leader resolved what the launch allows itself.
    pub fn policy(&self) -> Result<EgressPolicy> {
        match self {
            Self::None => Ok(EgressPolicy::None),
            Self::Public => Ok(EgressPolicy::Public),
            Self::Restricted(reference) => Ok(EgressPolicy::Restricted(*reference)),
            Self::Brokered(reference) => Ok(EgressPolicy::Brokered(*reference)),
            Self::Allow(_) => Err(Error::internal(
                "the hosts and brokers of a launch were not resolved to a policy",
            )),
        }
    }
}

impl Validate for Egress {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Allow(allowed) => allowed.validate(),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_private_backends_never_reach_more_than_their_caller() {
        let id = EgressId::new();
        let reference = |revision| {
            EgressPolicy::Restricted(PolicyReference {
                id,
                revision: NonZeroU64::new(revision).unwrap_or(NonZeroU64::MIN),
            })
        };
        let (none, public) = (EgressPolicy::None, EgressPolicy::Public);
        for backend in [none, public, reference(1), reference(2)] {
            assert!(public.covers(&backend));
        }
        assert!(none.covers(&none));
        assert!(!none.covers(&public));
        assert!(!none.covers(&reference(1)));
        assert!(reference(1).covers(&none));
        assert!(reference(1).covers(&reference(1)));
        assert!(!reference(1).covers(&reference(2)));
        assert!(!reference(1).covers(&public));
        let brokered = |revision| match reference(revision) {
            EgressPolicy::Restricted(reference) => EgressPolicy::Brokered(reference),
            other => other,
        };
        for backend in [none, public, reference(1), brokered(1)] {
            assert!(brokered(1).covers(&backend));
        }
        assert!(!brokered(1).covers(&reference(2)));
        assert!(!brokered(1).covers(&brokered(2)));
        assert!(!reference(1).covers(&brokered(1)));
    }
}
