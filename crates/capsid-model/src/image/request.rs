use capsid_core::named_enum;
use capsid_protocol::{ContentDigest, image::FailureCategory};
use serde::{Deserialize, Serialize};

use super::version::Tagged;
use crate::{PendingReason, ProjectId, RegistryReference, RequestId};

// Where a new image comes from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "ImageSource"))]
pub enum Source {
    // A registry, pulled with the project's login. The image gets the whole
    // reference as its name.
    Registry {
        reference: RegistryReference,
    },

    // An OCI layout in a tar that the caller uploaded.
    Archive {
        archive: ContentDigest,

        name: String,

        // Which image of the layout, by its `org.opencontainers.image.ref.name`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reference: Option<String>,
    },
}

impl Source {
    // The name that the image gets.
    pub fn name(&self) -> String {
        match self {
            Self::Registry { reference } => reference.to_string(),
            Self::Archive { name, .. } => name.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ImageRequest {
    pub request_id: RequestId,

    pub source: Source,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "ImageRequestState"))]
pub enum State {
    Queued {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<PendingReason>,
    },

    Resolving,

    Transferring,

    // Its layers are read and compared with their digests.
    Checking,

    Ready {
        image: Tagged,
    },

    Failed {
        reason: String,

        category: FailureCategory,
    },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum StateKind {
        Queued = "queued",
        Resolving = "resolving",
        Transferring = "transferring",
        Checking = "checking",
        Ready = "ready",
        Failed = "failed",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Queued { .. } => StateKind::Queued,
            Self::Resolving => StateKind::Resolving,
            Self::Transferring => StateKind::Transferring,
            Self::Checking => StateKind::Checking,
            Self::Ready { .. } => StateKind::Ready,
            Self::Failed { .. } => StateKind::Failed,
        }
    }

    pub fn pending(&self) -> bool {
        !matches!(self, Self::Ready { .. } | Self::Failed { .. })
    }
}

// How far a pull or an import is. The leader keeps it while it runs and for a
// while after; asking again under the same ID goes on with it, or finds the
// version that it made.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ImageOperation {
    pub request_id: RequestId,

    pub project: ProjectId,

    pub name: String,

    pub state: State,
}
