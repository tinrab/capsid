use serde::{Deserialize, Serialize};

use crate::{
    InstanceId, NodeId, ReplicaId, RevisionId, WorkloadId,
    placement::Blocked,
    workload::{Spec, UpdateSettings},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanRequest {
    pub spec: Spec,
}

// What a deploy checks the workload against before it changes anything: that
// it does not exist yet, or that it is still at a generation a plan saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Expectation {
    New,

    Generation { generation: u64 },
}

impl Expectation {
    pub fn holds(self, current: Option<u64>) -> bool {
        match self {
            Self::New => current.is_none(),
            Self::Generation { generation } => current == Some(generation),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Create,

    // A new revision of the template, which replaces the replicas.
    Update,

    // The same template at another replica count, failover policy, or
    // disruption budget.
    Scale,

    Unchanged,
}

// In the order the scheduler takes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    Keep,

    Launch,

    Replace,

    Retire,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlannedReplica {
    pub ordinal: u16,

    pub id: ReplicaId,

    pub change: Change,

    // The instance the replica runs now, which a replacement retires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<InstanceId>,

    // The worker a launch or replacement would get on the cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<Blocked>,

    // The instances of a lower priority that the launch would stop to make
    // room on `worker`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preempts: Vec<InstanceId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployPlan {
    pub name: String,

    pub action: Action,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload: Option<WorkloadId>,

    // The generation to pass back as `--expect`; absent for a new workload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<RevisionId>,

    pub replicas_before: u16,

    pub replicas_after: u16,

    // Fields of the template that change, as dotted paths into the manifest.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changes: Vec<String>,

    pub update: UpdateSettings,

    // In the order the scheduler would act on them.
    pub replicas: Vec<PlannedReplica>,

    // The template names an image a deploy resolves; the plan did not pull it.
    pub image_unresolved: bool,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}
