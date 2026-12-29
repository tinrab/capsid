use capsid_protocol::GuestResult;
use serde::{Deserialize, Serialize};

use crate::{AttemptId, InstanceId, RequestId};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ActionRequest {
    pub request_id: RequestId,

    // The replica to run in; the lowest ready ordinal when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordinal: Option<u16>,
}

// Where an action started, which its status reads name.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ActionStarted {
    pub ordinal: u16,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub result: GuestResult,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ActionStatusQuery {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    #[serde(default)]
    pub offset: u64,

    #[serde(default)]
    pub wait_ms: u64,
}
