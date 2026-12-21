use capsid_protocol::{ContentDigest, image::FailureCategory};
use serde::{Deserialize, Serialize};

use crate::{
    PendingReason, PreparationId, ProjectId, RegistryReference, RequestId, Runtime,
    image::ObjectSpec,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PullRequest {
    pub request_id: RequestId,

    pub reference: RegistryReference,

    #[serde(default)]
    pub runtime: Runtime,

    // The daemon sets this from the caller; a client's value is replaced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum State {
    Queued {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<PendingReason>,
    },

    Resolving,

    Transferring,

    Preparing,

    Ready,

    Failed {
        reason: String,

        category: FailureCategory,
    },
}

// The registry objects a pull resolved and pinned before transferring them.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Pinned {
    pub plan: ObjectSpec,

    pub root: ContentDigest,

    pub manifest: ContentDigest,

    pub objects: Vec<ObjectSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PullOperation {
    pub request: PullRequest,

    pub state: State,

    pub selection: Option<Pinned>,

    pub archive: Option<ObjectSpec>,

    pub preparation: Option<PreparationId>,
}

impl PullOperation {
    pub fn pending(&self) -> bool {
        !matches!(self.state, State::Ready | State::Failed { .. })
    }
}
