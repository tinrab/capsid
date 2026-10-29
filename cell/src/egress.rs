//! Immutable guest egress policy. Omitted legacy input remains isolated.

use serde::{Deserialize, Serialize};
use std::str::FromStr;

mod limits;
pub(crate) use limits::Budget;

/// Restricted destination policies and fixed-upstream broker configuration.
pub mod access;
/// Attempt-scoped authority and durable request/byte reservations.
pub mod grants;

/// Bounded host DNS and connections to validated public IPv4 destinations.
#[cfg(target_os = "linux")]
pub mod resolver;

/// Attempt-owned HTTP gateway transport and durable accounting adapters.
#[cfg(target_os = "linux")]
pub mod gateway;

/// Version of the guest network configuration contract.
pub const VERSION: u32 = 1;

/// Network access selected once for an instance and all retries of its creation.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EgressPolicy {
    /// No internet egress. An explicit private attachment may still add a NIC.
    #[default]
    None,
    /// IPv4 internet access with protected destinations blocked.
    Public,
    /// Exact destinations and broker routes pinned to an immutable policy revision.
    Restricted(access::Reference),
}

impl EgressPolicy {
    /// Preserve the serialized shape of older isolated requests.
    pub fn is_none(&self) -> bool {
        *self == Self::None
    }

    /// Whether every destination `other` may reach is also reachable under this policy.
    /// A private service backend must not reach more than its caller, or it could relay.
    pub fn covers(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Public, _) | (_, Self::None) => true,
            (Self::Restricted(caller), Self::Restricted(backend)) => caller == backend,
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
            _ => value
                .strip_prefix("restricted:")
                .ok_or("egress must be public, none, or restricted:UUID:REVISION")?
                .parse()
                .map(Self::Restricted)
                .map_err(|_| "invalid restricted policy reference"),
        }
    }
}

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
pub(crate) mod protection;
#[cfg(target_os = "linux")]
pub use linux::{
    LEASE_VERSION, NetworkLease, NetworkOptions, cleanup, preflight, preflight_private, run_dns,
    run_gateway, run_proxy,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_run_input_remains_isolated_and_keeps_its_original_wire_shape()
    -> Result<(), serde_json::Error> {
        let value = serde_json::json!({"name":"old", "image":"hello", "resources":crate::domain::ResourceLimits::default()});
        let run: crate::domain::RunSpec = serde_json::from_value(value)?;
        assert_eq!(run.egress, EgressPolicy::None);
        assert!(serde_json::to_value(&run)?.get("egress").is_none());
        let mut public = run.clone();
        public.egress = EgressPolicy::Public;
        assert_ne!(run, public);
        Ok(())
    }

    #[test]
    fn private_backends_never_reach_more_than_their_caller() {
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
    }
}
