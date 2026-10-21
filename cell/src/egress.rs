//! Immutable guest egress policy. Omitted legacy input remains isolated.

use serde::{Deserialize, Serialize};
use std::str::FromStr;

mod limits;
pub(crate) use limits::Budget;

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
}

impl EgressPolicy {
    /// Preserve the serialized shape of older isolated requests.
    pub fn is_none(&self) -> bool {
        *self == Self::None
    }
}

impl FromStr for EgressPolicy {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "none" => Ok(Self::None),
            "public" => Ok(Self::Public),
            _ => Err("egress must be public or none"),
        }
    }
}

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
pub use linux::{
    NetworkLease, NetworkOptions, cleanup, preflight, preflight_private, run_dns, run_gateway,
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
}
