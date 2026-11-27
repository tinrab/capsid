pub(crate) mod autoscale;
pub(crate) mod controller;
mod definition;
pub(crate) mod publishers;
pub(crate) mod sources;
pub(crate) mod updates;

use cell_model::{
    Instance, InstanceSpec, RequestId, RevisionId, TemplateId,
    autoscale::Inspection as AutoscaleInspection,
    job::Run,
    publication::Publication,
    workload::{DesiredSelection, Replica, Revision, Workload},
};
pub use definition::read_definition;
pub(crate) use publishers::Publishers;
use serde::{Deserialize, Serialize};

use crate::{
    error::Error,
    runs::{RunSource, RunStage},
    store::StoreError,
};

pub(crate) const MAX_OWNED_REPLICAS: usize = 64;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevisionInspection {
    #[serde(flatten)]
    pub revision: Revision,

    pub source: Acquisition,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Acquisition {
    pub revision: RevisionId,

    pub request_id: RequestId,

    pub state: AcquisitionState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AcquisitionState {
    Deferred,

    Queued,

    Acquiring {
        source: RunSource,

        stage: RunStage,
    },

    Ready {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        template: Option<TemplateId>,

        manifest: cell_protocol::ContentDigest,

        resolved: Box<InstanceSpec>,
    },

    Failed {
        reason: String,
    },
}

#[derive(Serialize, Deserialize)]
pub struct Inspection {
    #[serde(default)]
    pub autoscale: Option<AutoscaleInspection>,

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
}

#[derive(Serialize, Deserialize)]
pub struct ReplicaInspection {
    pub replica: Replica,

    pub source: Acquisition,

    pub instance: Option<Instance>,

    pub candidate: Option<Instance>,

    pub acquisition: Option<Acquisition>,
}

// Store infrastructure failures are retried by the next poll instead of failing a replica.
fn infrastructure(error: &Error) -> bool {
    matches!(
        error,
        Error::Store(
            StoreError::Sqlite(_)
                | StoreError::Json(_)
                | StoreError::Io(_)
                | StoreError::Authority(_)
        )
    )
}
