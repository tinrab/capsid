use std::fmt;

use capsid_core::{is_default, named_enum, range, units::MINUTE_MS};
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

const MAX_HANDOVER_MS: u64 = 10 * MINUTE_MS;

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

        range::check("handover_ms", self.handover_ms, 0..=MAX_HANDOVER_MS)?;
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

// A stop that waits for the replica to answer, until `deadline_at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Handover {
    pub reason: StopReason,

    pub deadline_at: UnixMillis,

    #[serde(default, skip_serializing_if = "is_default")]
    pub answered: bool,
}

impl Handover {
    // Whether the stop may go on.
    pub fn over(&self, now: UnixMillis) -> bool {
        self.answered || self.deadline_at.reached_by(now)
    }
}

// How many replicas of a workload voluntary disruptions may take down: drain
// moves, preemption, and rollouts that stop a replica before replacing it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "DisruptionBudget"))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Budget {
    MinReady(u16),

    MaxUnavailable(u16),
}

impl Validate for Budget {
    fn validate(&self) -> Result<()> {
        match *self {
            Self::MinReady(count) => range::check("min_ready", count, 0..=MAX_REPLICAS)?,
            Self::MaxUnavailable(count) => {
                range::check("max_unavailable", count, 0..=MAX_REPLICAS)?;
            }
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
