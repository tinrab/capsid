use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    Instance, InstanceSpec, RequestId, RevisionId, TemplateId, autoscale,
    job::Run,
    publication::Publication,
    run::{RunSource, RunStage},
    workload::{DesiredSelection, Replica, Revision, Workload},
};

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

        manifest: ContentDigest,

        resolved: Box<InstanceSpec>,
    },

    Failed {
        reason: String,
    },
}

#[derive(Serialize, Deserialize)]
pub struct Inspection {
    #[serde(default)]
    pub autoscale: Option<autoscale::Inspection>,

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
