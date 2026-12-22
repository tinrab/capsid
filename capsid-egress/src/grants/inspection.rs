use std::collections::BTreeMap;

use capsid_core::named_enum;
use capsid_model::{PolicyReference, RequestId, time::UnixMillis};
use serde::{Deserialize, Serialize};

use crate::{
    access::{BrokerRoute, Policy},
    grants::{Grant, Reservation, Usage},
};

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Authorization {
        Active = "active",
        Expired = "expired",
        Revoked = "revoked",
        ExecutionChanged = "execution_changed",
        ClockInvalid = "clock_invalid",
    }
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
    pub reference: PolicyReference,

    pub route: BrokerRoute,

    pub usage: Usage,

    pub remaining: Allowance,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub grant: Grant,

    pub inspected_at: UnixMillis,

    pub authorization: Authorization,

    pub policy: Policy,

    pub remaining: Allowance,

    pub brokers: BTreeMap<String, BrokerInspection>,

    pub open_operations: Vec<Reservation>,
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub enum OperationFilter {
        #[default]
        All = "all",
        Open = "open",
        Closed = "closed",
        Uncertain = "uncertain",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationPage {
    pub operations: Vec<Reservation>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<RequestId>,
}
