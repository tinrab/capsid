use std::fmt;

use serde::{Deserialize, Serialize};

use crate::{
    Validate,
    error::{Error, Result},
    workload::MAX_REPLICAS,
};

// What a replica's blocked reason starts with while it waits on the budget.
pub const BUDGET_REASON: &str = "disruption budget";

// How many replicas of a workload voluntary disruptions may take down: drain
// moves, preemption, and rollouts that stop a replica before replacing it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Budget {
    MinReady(u16),

    MaxUnavailable(u16),
}

impl Validate for Budget {
    fn validate(&self) -> Result<()> {
        let (Self::MinReady(count) | Self::MaxUnavailable(count)) = *self;
        if count > MAX_REPLICAS {
            return Err(Error::invalid(format!(
                "disruption budget counts must be 0..{MAX_REPLICAS}"
            )));
        }
        Ok(())
    }
}

impl Budget {
    // The replicas that must stay ready while `desired` are asked for.
    pub fn required(self, desired: u16) -> u16 {
        match self {
            Self::MinReady(count) => count,
            Self::MaxUnavailable(count) => desired.saturating_sub(count),
        }
    }
}

impl fmt::Display for Budget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MinReady(count) => write!(formatter, "min_ready={count}"),
            Self::MaxUnavailable(count) => write!(formatter, "max_unavailable={count}"),
        }
    }
}

// What a workload's budget allows now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Allowance {
    pub budget: Budget,

    pub ready: u16,

    pub required: u16,
}

impl Allowance {
    // How many more replicas a voluntary disruption may take down.
    pub fn spare(&self) -> u16 {
        self.ready.saturating_sub(self.required)
    }

    // Stable while the budget is, so that a replica's blocked reason, and the
    // event it makes, change only when the wait does.
    pub fn reason(&self) -> String {
        format!(
            "{BUDGET_REASON}: {} needs {} ready replicas",
            self.budget, self.required
        )
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing;

    use super::*;

    #[test]
    fn test_required_follows_the_desired_count_only_for_max_unavailable() {
        assert_eq!(Budget::MinReady(2).required(5), 2);
        assert_eq!(Budget::MaxUnavailable(1).required(5), 4);
        assert_eq!(Budget::MaxUnavailable(3).required(2), 0);
    }

    #[test]
    fn test_spare_never_goes_below_zero() {
        let allowance = Allowance {
            budget: Budget::MinReady(3),
            ready: 2,
            required: 3,
        };
        assert_eq!(allowance.spare(), 0);
        assert_eq!(
            Allowance {
                ready: 5,
                ..allowance
            }
            .spare(),
            2
        );
    }

    #[test]
    fn test_manifest_names_exactly_one_count() -> testing::Result {
        let budget: Budget = serde_json::from_str(r#"{"min_ready": 2}"#)?;
        assert_eq!(budget, Budget::MinReady(2));
        assert!(
            serde_json::from_str::<Budget>(r#"{"min_ready": 2, "max_unavailable": 1}"#).is_err()
        );
        assert!(Budget::MaxUnavailable(MAX_REPLICAS + 1).validate().is_err());
        Ok(())
    }
}
