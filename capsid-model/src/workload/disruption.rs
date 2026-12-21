use std::fmt;

use capsid_core::{is_default, named_enum, units::MINUTE_MS};
use serde::{Deserialize, Serialize};

use crate::{
    Name, Validate,
    error::{Error, Result},
    time::UnixMillis,
    workload::MAX_REPLICAS,
};

// What a replica's blocked reason starts with while it waits on the budget.
pub const BUDGET_REASON: &str = "disruption budget";

// What a replica's blocked reason starts with while Capsid waits for it to
// answer a stop.
pub const HANDOVER_REASON: &str = "handover";

pub const MAX_HANDOVER_MS: u64 = 10 * MINUTE_MS;

// What a workload asks of the voluntary disruptions of its replicas: a budget
// of how many may be down, a time for each to hand over before it stops, and
// the ledger whose holder stops last.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Disruption {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_ready: Option<u16>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_unavailable: Option<u16>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub handover_ms: u64,

    // A ledger the replicas bind; the one whose attempt holds its claim stops
    // after the others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger: Option<Name>,
}

impl Validate for Disruption {
    fn validate(&self) -> Result<()> {
        if self.min_ready.is_some() && self.max_unavailable.is_some() {
            return Err(Error::invalid(
                "a disruption budget names min_ready or max_unavailable, not both",
            ));
        }

        if let Some(budget) = self.budget() {
            budget.validate()?;
        }

        if self.handover_ms > MAX_HANDOVER_MS {
            return Err(Error::invalid(format!(
                "handover_ms must be 0..{MAX_HANDOVER_MS}"
            )));
        }
        Ok(())
    }
}

impl Disruption {
    pub fn budget(&self) -> Option<Budget> {
        self.min_ready
            .map(Budget::MinReady)
            .or_else(|| self.max_unavailable.map(Budget::MaxUnavailable))
    }
}

named_enum! {
    // Why Capsid stops a replica that hands over first.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StopReason {
        // Fewer replicas are wanted, or another sandbox needs the room.
        Retire = "retire",
        Update = "update",
        Drain = "drain",
        Move = "move",
    }
}

// A stop that waits for the replica to answer, until `deadline`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Handover {
    pub reason: StopReason,

    pub deadline: UnixMillis,

    #[serde(default, skip_serializing_if = "is_default")]
    pub answered: bool,
}

impl Handover {
    // Whether the stop may go on.
    pub fn over(&self, now: UnixMillis) -> bool {
        self.answered || self.deadline.reached_by(now)
    }
}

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
    fn test_manifest_names_at_most_one_count_and_a_bounded_handover() -> testing::Result {
        let disruption: Disruption =
            serde_json::from_str(r#"{"min_ready": 2, "handover_ms": 30000}"#)?;
        assert_eq!(disruption.budget(), Some(Budget::MinReady(2)));
        disruption.validate()?;
        assert_eq!(Disruption::default().budget(), None);
        let both: Disruption = serde_json::from_str(r#"{"min_ready": 2, "max_unavailable": 1}"#)?;
        assert!(both.validate().is_err());
        let long = Disruption {
            handover_ms: MAX_HANDOVER_MS + 1,
            ..Disruption::default()
        };
        assert!(long.validate().is_err());
        assert!(Budget::MaxUnavailable(MAX_REPLICAS + 1).validate().is_err());
        Ok(())
    }
}
