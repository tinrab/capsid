use std::fmt;

use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    InstanceId, InstanceSpec, NodeId, PreparationId, ProjectId, RegistryReference, RequestId,
    RunSpec, VolumeMount, WorkspaceMount, api::Creation, placement::Blocked,
};

// Larger outputs belong in a volume or a ledger.
pub const MAX_RESULT_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunSource {
    // A spec resolved when its pool or durable class was created or last
    // updated; the run starts it without acquiring an image.
    Resolved {
        manifest: ContentDigest,

        spec: Box<InstanceSpec>,
    },

    Registry {
        reference: RegistryReference,

        pull_request: RequestId,
    },

    Preparation {
        preparation: PreparationId,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStage {
    Capacity,

    // The project's quota has no room; the launch waits for some.
    Quota,

    Queued,

    Resolving,

    Transferring,

    Preparing,
}

impl fmt::Display for RunStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Capacity => "capacity",
            Self::Quota => "quota",
            Self::Queued => "queued",
            Self::Resolving => "resolving",
            Self::Transferring => "transferring",
            Self::Preparing => "preparing",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum State {
    // `blocked` says why a run waiting for capacity or quota has not started.
    Pending {
        stage: RunStage,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        blocked: Option<Blocked>,
    },

    Created {
        instance: InstanceId,
    },

    Failed {
        reason: String,
    },

    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunIntent {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<WorkspaceMount>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<VolumeMount>,

    pub request_id: RequestId,

    pub project: ProjectId,

    pub run: RunSpec,

    pub source: RunSource,

    pub state: State,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RunResponse {
    Created(Box<Creation>),

    Pending(Box<RunIntent>),
}
