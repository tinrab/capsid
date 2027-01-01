use capsid_core::{Category, units::DAY_MS};
use serde::{Deserialize, Serialize};

use crate::{ProjectId, RequestId, TokenId, access::Principal, time::UnixMillis};

pub const RETENTION_MS: u64 = 30 * DAY_MS;

pub const MAX_ENTRIES: u64 = 100_000;

pub const DEFAULT_LIMIT: u32 = 100;

pub const MAX_LIMIT: u32 = 10_000;

// One mutating API request, after it was answered. The request body is not
// kept: it may hold secrets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub sequence: u64,

    pub at: UnixMillis,

    pub principal: Principal,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,

    pub method: String,

    pub route: String,

    pub path: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<RequestId>,

    pub status: u16,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<Category>,

    // The client's address, for a connection to the SSH gateway.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer: Option<String>,
}

impl Entry {
    pub fn token(&self) -> Option<TokenId> {
        match &self.principal {
            Principal::Token { id, .. } => Some(*id),
            Principal::Root
            | Principal::Guest { .. }
            | Principal::Script { .. }
            | Principal::Ssh { .. }
            | Principal::Person { .. }
            | Principal::ApiKey { .. }
            | Principal::Route { .. } => None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Query {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<TokenId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}
