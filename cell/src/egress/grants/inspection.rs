use std::{collections::BTreeMap, fmt, io, str::FromStr};

use serde::{Deserialize, Serialize};

use super::{Grant, Reservation, Usage};
use crate::{
    domain::RequestId,
    egress::access::{BrokerRoute, Policy, Reference},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Authorization {
    Active,

    Expired,

    Revoked,

    ExecutionChanged,

    ClockInvalid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Allowance {
    pub concurrent: u16,

    pub requests: u64,

    pub bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerInspection {
    pub reference: Reference,

    pub route: BrokerRoute,

    pub usage: Usage,

    pub remaining: Allowance,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub grant: Grant,

    pub inspected_millis: i64,

    pub authorization: Authorization,

    pub policy: Policy,

    pub remaining: Allowance,

    pub brokers: BTreeMap<String, BrokerInspection>,

    pub open_operations: Vec<Reservation>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationFilter {
    #[default]
    All,

    Open,

    Closed,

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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationPage {
    pub operations: Vec<Reservation>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<RequestId>,
}
