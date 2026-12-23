use capsid_core::{Category, is_default, named_enum};
use serde::{Deserialize, Serialize};

use crate::{AttemptId, InstanceId, OperationId, RequestId};

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum OperationKind {
        Create = "create",
        Start = "start",
        Stop = "stop",
        Remove = "remove",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum OperationState {
    Pending,

    Complete,

    Failed {
        reason: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        category: Option<Category>,
    },
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum OperationSource {
        #[default]
        Operator = "operator",
        Restart = "restart",
        Rollout = "rollout",
        Job = "job",
    }
}

impl OperationSource {
    pub fn is_operator(&self) -> bool {
        *self == Self::Operator
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Operation {
    #[serde(default, skip_serializing_if = "is_default")]
    pub source: OperationSource,

    pub id: OperationId,

    pub request_id: RequestId,

    pub instance: InstanceId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<AttemptId>,

    pub action: OperationKind,

    pub state: OperationState,
}
