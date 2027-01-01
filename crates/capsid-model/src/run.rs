use capsid_core::{
    named_enum,
    units::{MIB, bytes_usize},
};
use serde::{Deserialize, Serialize};

use crate::{
    InstanceId, InstanceSpec, ProjectId, RequestId, RunSpec, VolumeMount, WorkspaceMount,
    api::Creation, placement::Blocked,
};

// Larger outputs belong in a volume or a ledger.
pub const MAX_RESULT_BYTES: usize = bytes_usize(MIB);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunSource {
    // Its image is there. A pool and a durable class resolve the spec when
    // they are created or updated, and a run when it is accepted.
    Resolved {
        spec: Box<InstanceSpec>,
    },

    // The project had no image by the name that the run gives.
    Awaited {
        // The image request that pulls it.
        request: RequestId,
    },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum RunStage {
        Capacity = "capacity",
        // The project's quota has no room; the launch waits for some.
        Quota = "quota",
        Queued = "queued",
        Resolving = "resolving",
        Transferring = "transferring",
        Checking = "checking",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "RunState"))]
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

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StateKind {
        Pending = "pending",
        Created = "created",
        Failed = "failed",
        Cancelled = "cancelled",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Pending { .. } => StateKind::Pending,
            Self::Created { .. } => StateKind::Created,
            Self::Failed { .. } => StateKind::Failed,
            Self::Cancelled => StateKind::Cancelled,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RunIntent {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<WorkspaceMount>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<VolumeMount>,

    pub request_id: RequestId,

    pub project: ProjectId,

    pub run: RunSpec,

    pub source: RunSource,

    pub state: State,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum RunResponse {
    Created(Box<Creation>),

    Pending(Box<RunIntent>),
}

impl RunResponse {
    // The leader gets the image. That takes as long as it is large, so no limit
    // on a launch counts it.
    pub fn awaits_image(&self) -> bool {
        let Self::Pending(intent) = self else {
            return false;
        };
        matches!(
            intent.state,
            State::Pending {
                stage: RunStage::Queued
                    | RunStage::Resolving
                    | RunStage::Transferring
                    | RunStage::Checking,
                ..
            }
        )
    }
}
