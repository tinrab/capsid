//! Administrator metadata. These types contain references, never resolved credentials.

use std::{collections::BTreeMap, fmt, io, str::FromStr};

use serde::{Deserialize, Serialize};

use super::{Grant, Reservation, Usage};
use crate::{
    domain::RequestId,
    egress::access::{BrokerRoute, Policy, Reference},
};

/// Execution authorization at inspection time, independent of quota balances.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Authorization {
    /// Ledger authorization is current; transports still authenticate the owner.
    Active,
    /// The accepted grant deadline has passed.
    Expired,
    /// An administrator or confirmed termination permanently revoked the grant.
    Revoked,
    /// The accepted instance, attempt, owner, or policy is no longer current.
    ExecutionChanged,
    /// Controller time precedes a retained accounting observation.
    ClockInvalid,
}

/// Nonrefundable budget balances. Authorization still governs whether they can be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Allowance {
    /// Unoccupied concurrent-operation slots.
    pub concurrent: u16,
    /// Requests not yet charged to this allowance.
    pub requests: u64,
    /// Bytes not yet reserved, including conservative credit reservations.
    pub bytes: u64,
}

/// A pinned broker configuration and its effective overall/per-route balances.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerInspection {
    /// Immutable catalogue revision selected by the policy.
    pub reference: Reference,
    /// Fixed destination, rules, limits, and secret reference; never the secret value.
    pub route: BrokerRoute,
    /// Cumulative charges and outstanding handler ownership for this route.
    pub usage: Usage,
    /// The lesser of this route's and the overall policy's remaining balances.
    pub remaining: Allowance,
}

/// A consistent administrator view, including expired and revoked grants.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    /// Immutable execution scope and retained accounting.
    pub grant: Grant,
    /// Controller wall clock used for the authorization decision.
    pub inspected_millis: i64,
    /// Current execution authorization, separate from finite budget balances.
    pub authorization: Authorization,
    /// Effective pinned policy; editing its current name does not change this view.
    pub policy: Policy,
    /// Overall policy balances, retained even after revocation.
    pub remaining: Allowance,
    /// Effective pinned routes with independent charged usage.
    pub brokers: BTreeMap<String, BrokerInspection>,
    /// At most 64 unclosed operations that still own concurrency slots. They may
    /// be serving or awaiting cleanup; only acknowledged closure releases ownership.
    pub open_operations: Vec<Reservation>,
}

/// Select retained accounting evidence without inspecting payloads or query strings.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationFilter {
    /// Every retained operation.
    #[default]
    All,
    /// Admitted or dispatched operations still owning cleanup.
    Open,
    /// Acknowledged handler termination, including uncertain outcomes.
    Closed,
    /// Closed operations whose upstream effects remain uncertain.
    Uncertain,
}

impl fmt::Display for OperationFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::All => "all",
            Self::Open => "open",
            Self::Closed => "closed",
            Self::Uncertain => "uncertain",
        })
    }
}

impl FromStr for OperationFilter {
    type Err = io::Error;
    fn from_str(value: &str) -> io::Result<Self> {
        match value {
            "all" => Ok(Self::All),
            "open" => Ok(Self::Open),
            "closed" => Ok(Self::Closed),
            "uncertain" => Ok(Self::Uncertain),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "operation state must be all, open, closed, or uncertain",
            )),
        }
    }
}

/// A bounded page in operation-ID order, scoped to one grant.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationPage {
    /// At most 64 retained records, excluding request/response payloads and queries.
    pub operations: Vec<Reservation>,
    /// Continue with this ID and the same filter; absent on the final page.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<RequestId>,
}
