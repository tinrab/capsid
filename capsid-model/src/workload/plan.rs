use capsid_core::named_enum;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    InstanceId, Name, NodeId, ReplicaId, RevisionId, WorkloadId,
    admission::Outcome,
    placement::Blocked,
    workload::{Spec, UpdateSettings},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PlanRequest {
    pub spec: Spec,
}

// What a deploy checks the workload against before it changes anything: that
// it does not exist yet, or that it is still at a generation a plan saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Action {
        Create = "create",
        // A new revision of the template, which replaces the replicas.
        Update = "update",
        // The same template at another replica count, failover policy, or
        // disruption budget.
        Scale = "scale",
        Unchanged = "unchanged",
    }
}

named_enum! {
    // In the order the scheduler takes them.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Change {
        Keep = "keep",
        Launch = "launch",
        Replace = "replace",
        Retire = "retire",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeployPlan {
    pub name: Name,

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

    // What each admission hook did to the spec, in the order they ran.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub admission: Vec<Outcome>,
}

const MAX_CHANGES: usize = 64;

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

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn test_changed_paths_name_nested_fields_up_to_a_bound() {
        let before = json!({"argv": ["serve"], "resources": {"memory_mib": 128, "vcpus": 1}});
        let after = json!({
            "argv": ["serve"],
            "egress": "none",
            "resources": {"memory_mib": 256, "vcpus": 1},
        });
        assert_eq!(
            changed_paths(&before, &after),
            vec!["egress", "resources.memory_mib"]
        );
        let many = Value::Object(
            (0..100)
                .map(|field| (format!("f{field:03}"), json!(field)))
                .collect(),
        );
        let paths = changed_paths(&json!({}), &many);
        assert_eq!(paths.len(), MAX_CHANGES);
        assert_eq!(paths.last().map(String::as_str), Some("and 37 more"));
    }
}
