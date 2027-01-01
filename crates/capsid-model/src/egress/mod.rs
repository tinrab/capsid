mod allowed;
mod form;
pub mod host;
mod status;

use std::{fmt, num::NonZeroU64, str::FromStr};

pub use allowed::{Allowed, AllowedHost, HTTPS_PORT, MAX_HOSTS, MAX_SECRETS, SecretHost};
pub use form::CredentialForm;
use serde::{Deserialize, Serialize};
pub use status::{HostTraffic, Left, MAX_REFUSALS, Refusal, RefusalReason, Status, Traffic};

use crate::{
    EgressId, Name, Validate,
    error::{Error, Result},
    revision,
};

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

// The policy that an instance follows, at its newest revision. Every revision
// of a policy has the same `public`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PolicyUse {
    pub id: EgressId,

    // Whether everything on the internet is reached directly.
    pub public: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum EgressPolicy {
    // No network card.
    #[default]
    None,

    // A network that leads nowhere, which can be opened later.
    Closed,

    Public,

    Follows(PolicyUse),
}

impl EgressPolicy {
    pub fn policy(&self) -> Option<EgressId> {
        match self {
            Self::None | Self::Closed | Self::Public => None,
            Self::Follows(policy) => Some(policy.id),
        }
    }

    pub fn public(&self) -> bool {
        matches!(
            self,
            Self::Public | Self::Follows(PolicyUse { public: true, .. })
        )
    }

    // Whether the helper of an attempt asks the leader what it may connect.
    pub fn is_governed(&self) -> bool {
        matches!(self, Self::Closed | Self::Follows(_))
    }

    pub fn covers(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Public, _) | (_, Self::None | Self::Closed) => true,
            (_, Self::Public) => self.public(),
            (Self::Follows(caller), Self::Follows(backend)) => caller == backend,
            _ => false,
        }
    }
}

impl fmt::Display for EgressPolicy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => formatter.write_str("none"),
            Self::Closed => formatter.write_str("closed"),
            Self::Public => formatter.write_str("public"),
            Self::Follows(policy) => write!(formatter, "policy {}", policy.id),
        }
    }
}

// What a launch may reach. For a policy's name, and for what it allows itself,
// the leader puts the policy in their place when it accepts the launch.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Egress {
    #[default]
    None,

    Closed,

    Public,

    Policy(Name),

    Allow(Allowed),

    Follows(PolicyUse),
}

impl From<EgressPolicy> for Egress {
    fn from(policy: EgressPolicy) -> Self {
        match policy {
            EgressPolicy::None => Self::None,
            EgressPolicy::Closed => Self::Closed,
            EgressPolicy::Public => Self::Public,
            EgressPolicy::Follows(policy) => Self::Follows(policy),
        }
    }
}

impl Egress {
    // The policy, once the leader resolved what the launch names.
    pub fn policy(&self) -> Result<EgressPolicy> {
        match self {
            Self::None => Ok(EgressPolicy::None),
            Self::Closed => Ok(EgressPolicy::Closed),
            Self::Public => Ok(EgressPolicy::Public),
            Self::Follows(policy) => Ok(EgressPolicy::Follows(*policy)),
            Self::Policy(_) | Self::Allow(_) => Err(Error::internal(
                "the egress of a launch was not resolved to a policy",
            )),
        }
    }

    // The variables of the launch that get a placeholder.
    pub fn variables(&self) -> impl Iterator<Item = &str> {
        match self {
            Self::Allow(allowed) => Some(allowed.variables()),
            _ => None,
        }
        .into_iter()
        .flatten()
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
        let policy = |public| {
            EgressPolicy::Follows(PolicyUse {
                id: EgressId::new(),
                public,
            })
        };
        let (none, closed, public) = (
            EgressPolicy::None,
            EgressPolicy::Closed,
            EgressPolicy::Public,
        );
        let (hosts, open) = (policy(false), policy(true));
        for backend in [none, closed, public, hosts, open] {
            assert!(public.covers(&backend));
            assert!(backend.covers(&backend));
            assert!(backend.covers(&none));
        }

        for (caller, backend) in [
            (none, public),
            (closed, hosts),
            (hosts, public),
            (hosts, policy(false)),
            (hosts, open),
            (open, hosts),
        ] {
            assert!(!caller.covers(&backend), "{caller} {backend}");
        }
        assert!(open.covers(&public));
    }
}
