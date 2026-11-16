use serde::{Deserialize, Serialize};

use crate::{
    domain::{AttemptId, InstanceId, OperationId, RequestId, is_default},
    error::Category,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationKind {
    Create,

    Start,

    Stop,

    Remove,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OperationState {
    Pending,

    Complete,

    Failed {
        reason: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<Category>,
    },
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
