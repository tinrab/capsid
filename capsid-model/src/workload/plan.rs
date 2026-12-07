use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    InstanceId, NodeId, ReplicaId, RevisionId, WorkloadId,
    placement::Blocked,
    workload::{Spec, UpdateStrategy},
};

// How many changed fields a plan lists; past it, the last entry says how many
// more there are.
pub const MAX_CHANGES: usize = 64;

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

    // The same template at another replica count or failover policy.
    Scale,

    Unchanged,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<ReplicaId>,

    pub change: Change,

    // The instance the replica runs now, which a replacement retires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<InstanceId>,

    // The worker a launch or replacement would get on the cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<Blocked>,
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

    pub strategy: UpdateStrategy,

    // In the order the scheduler would act on them.
    pub replicas: Vec<PlannedReplica>,

    // The template names an image a deploy resolves; the plan did not pull it.
    pub image_unresolved: bool,
}

// The dotted paths at which two manifests differ: objects are compared key by
// key, and anything else as a whole.
pub fn changed_paths(before: &Value, after: &Value) -> Vec<String> {
    let mut paths = Vec::new();
    collect(before, after, "", &mut paths);
    if paths.len() > MAX_CHANGES {
        let more = paths.len() - (MAX_CHANGES - 1);
        paths.truncate(MAX_CHANGES - 1);
        paths.push(format!("and {more} more"));
    }
    paths
}

fn collect(before: &Value, after: &Value, prefix: &str, paths: &mut Vec<String>) {
    match (before, after) {
        (Value::Object(before), Value::Object(after)) => {
            let mut keys = before.keys().chain(after.keys()).collect::<Vec<_>>();
            keys.sort_unstable();
            keys.dedup();
            for key in keys {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                let missing = Value::Null;
                collect(
                    before.get(key).unwrap_or(&missing),
                    after.get(key).unwrap_or(&missing),
                    &path,
                    paths,
                );
            }
        }
        (before, after) if before != after => paths.push(prefix.to_owned()),
        _ => {}
    }
}
