use capsid_core::named_enum;
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    CustomObjectId, Instance, InstanceSpec, RequestId, RevisionId, autoscale,
    job::Run,
    publication::Publication,
    run::{RunSource, RunStage},
    workload::{Allowance, DesiredSelection, Replica, Revision, Workload},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct RevisionInspection {
    #[serde(flatten)]
    pub revision: Revision,

    pub source: Acquisition,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Acquisition {
    pub revision: RevisionId,

    pub request_id: RequestId,

    pub state: AcquisitionState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AcquisitionState {
    Deferred,

    Queued,

    Acquiring {
        source: RunSource,

        stage: RunStage,
    },

    Ready {
        manifest: ContentDigest,

        resolved: Box<InstanceSpec>,
    },

    Failed {
        reason: String,
    },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum AcquisitionStateKind {
        Deferred = "deferred",
        Queued = "queued",
        Acquiring = "acquiring",
        Ready = "ready",
        Failed = "failed",
    }
}

impl AcquisitionState {
    pub fn kind(&self) -> AcquisitionStateKind {
        match self {
            Self::Deferred => AcquisitionStateKind::Deferred,
            Self::Queued => AcquisitionStateKind::Queued,
            Self::Acquiring { .. } => AcquisitionStateKind::Acquiring,
            Self::Ready { .. } => AcquisitionStateKind::Ready,
            Self::Failed { .. } => AcquisitionStateKind::Failed,
        }
    }
}

// no-slop-allow: require-deny-unknown-fields -- `#[serde(flatten)]` embeds it in a child's inspection
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Inspection {
    #[serde(default)]
    pub autoscale: Option<autoscale::Inspection>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disruption: Option<Allowance>,

    pub source: Acquisition,

    pub replicas: Vec<ReplicaInspection>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<Run>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_submission: Option<Run>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission: Option<DesiredSelection>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate: Option<Instance>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication: Option<Publication>,

    pub workload: Workload,

    pub revision: Revision,

    pub acquisition: Option<Acquisition>,

    pub instance: Option<Instance>,

    // The object of a kind that owns it, which it goes with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<CustomObjectId>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReplicaInspection {
    pub replica: Replica,

    pub source: Acquisition,

    pub instance: Option<Instance>,

    pub candidate: Option<Instance>,

    pub acquisition: Option<Acquisition>,
}
