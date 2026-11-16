use std::str::FromStr;

use serde::{Deserialize, Serialize};

mod limits;

pub(crate) use limits::Budget;

pub mod access;

pub mod grants;

#[cfg(target_os = "linux")]
pub mod resolver;

#[cfg(target_os = "linux")]
pub mod gateway;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EgressPolicy {
    #[default]
    None,

    Public,

    Restricted(access::Reference),

    Brokered(access::Reference),
}

impl EgressPolicy {
    pub fn policy(&self) -> Option<access::Reference> {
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

impl FromStr for EgressPolicy {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "none" => Ok(Self::None),
            "public" => Ok(Self::Public),
            _ => {
                let (policy, reference) = value.split_once(':').ok_or(
                    "egress must be public, none, restricted:UUID:REVISION, or brokered:UUID:REVISION",
                )?;
                let reference = reference
                    .parse()
                    .map_err(|_| "invalid egress policy reference")?;
                match policy {
                    "restricted" => Ok(Self::Restricted(reference)),
                    "brokered" => Ok(Self::Brokered(reference)),
                    _ => Err(
                        "egress must be public, none, restricted:UUID:REVISION, or brokered:UUID:REVISION",
                    ),
                }
            }
        }
    }
}

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
pub(crate) mod protection;

#[cfg(target_os = "linux")]
pub use linux::{
    NetworkLease, NetworkOptions, NetworkPlan, cleanup, preflight, preflight_private, run_dns,
    run_gateway, run_proxy,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_private_backends_never_reach_more_than_their_caller() {
        let reference = |revision| {
            EgressPolicy::Restricted(access::Reference {
                id: uuid::Uuid::from_u128(1),
                revision: std::num::NonZeroU64::new(revision).unwrap_or(std::num::NonZeroU64::MIN),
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
