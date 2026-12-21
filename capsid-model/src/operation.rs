use capsid_core::{Category, is_default};
use serde::{Deserialize, Serialize};

use crate::{AttemptId, InstanceId, OperationId, RequestId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum OperationKind {
    Create,

    Start,

    Stop,

    Remove,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OperationState {
    Pending,

    Complete,

    Failed {
        reason: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        category: Option<Category>,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum OperationSource {
    #[default]
    Operator,

    Restart,

    Rollout,

    Job,
}

impl OperationSource {
    pub fn is_operator(&self) -> bool {
        *self == Self::Operator
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Operation {
    #[serde(default, skip_serializing_if = "is_default")]
    pub source: OperationSource,

    pub id: OperationId,

    pub request: RequestId,

    pub instance: InstanceId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<AttemptId>,

    pub action: OperationKind,

    pub state: OperationState,
}
